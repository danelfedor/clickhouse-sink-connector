"""
#r/ -- ============================================================================
# -- FileName     : clickhouse_table_checksum
# -- Date         : 
# -- Summary      : calculate a checksum for a clickhouse table 
# -- Credits      : https://www.sisense.com/blog/hashing-tables-to-ensure-consistency-in-postgres-redshift-and-mysql/               
# --                
"""
import argparse
import concurrent.futures
import datetime
import hashlib
import json
import logging
import os
import re
import sys
import traceback
import warnings
from db.clickhouse import *
from sys import argv

runTime = datetime.datetime.now().strftime("%Y.%m.%d-%H.%M.%S")


def get_connection(clickhouse_user, clickhouse_password):

    conn = clickhouse_connection(args.clickhouse_host, database=args.clickhouse_database,
                                 user=clickhouse_user, password=clickhouse_password,
                                 port=args.clickhouse_port,
                                 secure=args.secure)
    return conn


def compute_checksum(table, clickhouse_user, clickhouse_password, statements):

    conn = get_connection(clickhouse_user, clickhouse_password)

    debug_out = None
    if args.debug_output:
        out_file = f"out.{table}.ch.txt"
        #logging.info(f"Debug output to {out_file}")
        debug_out = open(out_file, 'w')
    else:
        logging.info("Skipping writing to file")
    try:
        for statement in statements:
            sql = statement
            (result, rowcount) = execute_sql(conn, sql)
            if rowcount != -1:
                logging.debug("Rows affected "+str(rowcount))
            if result != None and rowcount > 0:
                if args.json_rows:
                    for row in result:
                        debug_out.write(json.dumps([None if value is None else str(value) for value in row]) + "\n")
                    continue
                x = [element for tupl in result for element in tupl]

                md5_sum = ""
                cnt = -1
                if args.debug_output:
                    for line in x:
                        if isinstance(line, bytes):
                            debug_out.write(line.decode('utf-8'))
                        else:
                            debug_out.write(line)
                        debug_out.write('\n')
                else:
                    for line in x:
                        logging.debug(str(line))
                        md5_sum += str(line) + '#'
                        if cnt == - 1:
                            cnt = str(line)

                    logging.debug(md5_sum)
                    m = hashlib.md5()
                    m.update(md5_sum.encode('utf-8'))
                    logging.info("Checksum for table "+args.clickhouse_database +
                                 "."+table+" = "+m.hexdigest() + " count "+str(cnt))

    finally:
        if debug_out:
            debug_out.close()
        conn.close()


def metadata_columns(engine, names):
    return replication_columns(engine, names, args.sign_column, args.new_rmt, args.exclude_columns)


def get_table_checksum_query(conn, table):
    rows, engine = table_metadata(conn, args.clickhouse_database, table)
    excluded, predicate = metadata_columns(engine, {row[0] for row in rows})
    rowset = [row for row in rows if row[0] not in excluded]
    if not rowset:
        raise ValueError(f"No comparable columns for {table}")

    expressions = []
    nullables = []
    for name, data_type, is_nullable, numeric_scale in rowset:
        column = '"' + name.replace('"', '""') + '"'
        if is_nullable:
            nullables.append(column)
        if data_type in ("Bool", "Nullable(Bool)"):
            expression = f"toString(toUInt8({column}))"
        elif "Decimal" in data_type:
            expression = f"toDecimalString({column}, {numeric_scale})"
        elif "DateTime" in data_type:
            value = f"least(toString({column}), '{args.max_datetime_value}')"
            expression = f"if(position({value}, '.') > 0, trim(TRAILING '.' FROM trim(TRAILING '0' FROM {value})), {value})"
        elif name in args.hex_columns:
            expression = f"toString(unhex({column}))"
        else:
            expression = f"toString({column})"
        expressions.append(f"if(isNull({column}), NULL, {expression})" if is_nullable else expression)

    if args.json_rows:
        select = ", ".join(expressions)
    else:
        # Match MySQL CONCAT_WS, which drops NULLs including the leading delimiter.
        if nullables:
            expressions.append("concat(" + ",".join(f"toString(isNull({col}))" for col in nullables) + ")")
        select = "arrayStringConcat(arrayFilter(x -> isNotNull(x), [" + ",".join(expressions) + "]), '#')"
    return select, predicate, engine


def select_table_statements(table, select_query, _where, predicate, engine):
    source = qualified_table(args.clickhouse_database, table, engine)
    limit = " limit " + args.debug_limit if args.debug_limit else ""
    where = _where or "1=1"
    if predicate:
        where = f"({where}) and {predicate}"
    if args.debug_output:
        return [f"select {select_query} from {source} where {where} {limit}"]

    sql = """ select
      count(*) as "cnt",
      coalesce(sum(reinterpretAsInt64(reverse(unhex(substring(hash, 1, 8))))),0) as "a",
      coalesce(sum(reinterpretAsInt64(reverse(unhex(substring(hash, 9, 8))))),0) as "b",
      coalesce(sum(reinterpretAsInt64(reverse(unhex(substring(hash, 17, 8))))),0) as "c",
      coalesce(sum(reinterpretAsInt64(reverse(unhex(substring(hash, 25, 8))))),0) as "d"
    from (
     select hex(MD5(

       {select_query}

      )) as "hash"

      from {source} where {where} {limit}
	  
	  ) as t""".format(select_query=select_query, source=source, where=where, limit=limit)
    return [sql]


def get_tables_from_regex(conn):
    if args.no_wc:
        return [[args.tables_regex]]

    query = "select name from system.tables where database=%(db)s and match(name, %(pattern)s) order by 1"
    rows, _ = execute_sql(conn, query, {"db": args.clickhouse_database, "pattern": args.tables_regex})
    return rows


def calculate_checksum(table, clickhouse_user, clickhouse_password, where):
    if args.ignore_tables_regex:
        rex_ignore_tables = re.compile(args.ignore_tables_regex, re.IGNORECASE)
        if rex_ignore_tables.match(table):
            logging.info("Ignoring "+table + " due to ignore_regex_tables")
            return
    conn = get_connection(clickhouse_user, clickhouse_password)
    try:
        select_query, predicate, engine = get_table_checksum_query(conn, table)
    finally:
        conn.close()
    statements = select_table_statements(table, select_query, where, predicate, engine)
    compute_checksum(table, clickhouse_user, clickhouse_password, statements)


# hack to add the user to the logger, which needs it apparently
old_factory = logging.getLogRecordFactory()


def record_factory(*args, **kwargs):
    record = old_factory(*args, **kwargs)
    record.user = "me"
    return record


logging.setLogRecordFactory(record_factory)

def main():

    parser = argparse.ArgumentParser(description='''
  Compute the table checksum using the same technique as pt-checksum, md5 algorithm.

          ''')
    # Required
    parser.add_argument('--clickhouse_host',
                        help='ClickHouse host', default=os.getenv('CLICKHOUSE_HOST'), required=not os.getenv('CLICKHOUSE_HOST'))
    parser.add_argument('--clickhouse_user', default=os.getenv('CLICKHOUSE_USER'),
                        help='ClickHouse user', required=False)
    parser.add_argument('--clickhouse_password',
                        help='CH password (discouraged option use a configuration file)', required=False, default=None)
    parser.add_argument('--clickhouse_config_file',
                        help='CH config file either xml or yaml, default is ./clickhouse-client.xml', required=False, default='./clickhouse-client.xml')
    parser.add_argument('--clickhouse_database',
                        help='ClickHouse database', default=os.getenv('CLICKHOUSE_DATABASE'), required=not os.getenv('CLICKHOUSE_DATABASE'))
    parser.add_argument('--clickhouse_port',
                        help='ClickHouse port', default=os.getenv("CLICKHOUSE_PORT", "9000"), type=int, required=False)
    parser.add_argument('--secure',
                        help='True or False', type=boolean_option, default=False, required=False)
    parser.add_argument('--sign_column', default=os.getenv('CLICKHOUSE_SIGN_COLUMN'), help='Override the detected marker column, or pass an empty string to disable filtering')
    parser.add_argument('--new_rmt', nargs='?', const=True, type=boolean_option, help='Use 0 for live rows instead of a positive sign')
    parser.add_argument('--tables_regex', help='table regexp', default='.*')
    parser.add_argument('--where', help='where clause', required=False)
    parser.add_argument('--order_by', help='order by` clause', required=False)
    parser.add_argument('--ignore_tables_regex',
                        help='Ignore table regexp', required=False)
    parser.add_argument('--no_wc', action='store_true', default=False,
                        help='Runs wc first to determine the table names from the regex', required=False)
    parser.add_argument('--json_rows', action='store_true', help='Write one JSON array per debug row, retaining NULLs and field boundaries')
    parser.add_argument('--debug_output', action='store_true', default=False,
                        help='Output the raw format to a file called out.txt', required=False)
    parser.add_argument(
        '--debug_limit', help='Limit the debug output in lines', required=False)
    parser.add_argument(
        '--hex_columns', help='columns to convert to hex', nargs='+', default=[])
    parser.add_argument('--debug', dest='debug',
                        action='store_true', default=False)
    # TODO change this to standard MaterializedMySQL columns https://github.com/Altinity/clickhouse-sink-connector/issues/78
    excluded = os.getenv('CLICKHOUSE_EXCLUDE_COLUMNS')
    parser.add_argument('--exclude_columns', '--exclude-columns', nargs='*',
                        default=[excluded] if excluded else None, help='Override detected metadata columns')
    parser.add_argument('--threads', type=int,
                        help='number of parallel threads', default=1)
    parser.add_argument(
            '--max_datetime_value', help='Maximum Datetime64 datetime', default='9999-12-31 23:59:59.999999', required=False)

    global args
    args = parser.parse_args()
    if args.json_rows:
        args.debug_output = True

    root = logging.getLogger()
    root.setLevel(logging.INFO)

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(logging.INFO)

    formatter = logging.Formatter(
        '%(asctime)s - %(levelname)s - %(threadName)s - %(message)s')
    handler.setFormatter(formatter)
    root.addHandler(handler)

    if args.debug:
        root.setLevel(logging.DEBUG)
        handler.setLevel(logging.DEBUG)

    clickhouse_user = args.clickhouse_user
    clickhouse_password = args.clickhouse_password if args.clickhouse_password is not None else os.getenv("CLICKHOUSE_PASSWORD")

    # check parameters
    if clickhouse_password is not None:
        if args.clickhouse_password is not None:
            logging.warning("Using password on the command line is not secure, please specify a config file ")
        if not clickhouse_user:
            parser.error("--clickhouse_user must be specified when using a password")
    else:
        config_file = args.clickhouse_config_file
        (clickhouse_user, clickhouse_password) = resolve_credentials_from_config(config_file)
    try:
        conn =  get_connection(clickhouse_user, clickhouse_password)
        try:
            tables = get_tables_from_regex(conn)
        finally:
            conn.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.threads) as executor:
            futures = []
            for table in tables:
              futures.append(executor.submit(calculate_checksum, table[0], clickhouse_user, clickhouse_password, args.where))
            for future in concurrent.futures.as_completed(futures):
              if future.exception() is not None:
                raise future.exception()

    except (KeyboardInterrupt, SystemExit):
        logging.info("Received interrupt")
        os._exit(1)
    except Exception as e:
        logging.error("Exception in main thread : " + str(e))
        logging.error(traceback.format_exc())
        sys.exit(1)
    logging.debug("Exiting Main Thread")
    sys.exit(0)


if __name__ == '__main__':
    main()
