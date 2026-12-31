# -- ============================================================================
"""
# -- ============================================================================
# -- FileName     : mysql_table_checksum
# -- Date         :
# -- Summary      : calculate a checksum for a mysql table 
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
from db.mysql import *

runTime = datetime.datetime.now().strftime("%Y.%m.%d-%H.%M.%S")


def compute_checksum(table, statements, conn):
    sql = ""
    debug_out = None
    result = None
    if args.debug_output:
        out_file = f"out.{table}.mysql.txt"
        # logging.info(f"Debug output to {out_file}")
        debug_out = open(out_file, 'a')
    try:
        for statement in statements:
            sql = statement

            (result, rowcount) = execute_mysql(conn, sql)
            if rowcount != -1:
                logging.debug("Rows affected "+str(rowcount))
            if result != None and result.returns_rows == True:
                if args.json_rows:
                    for row in result:
                        debug_out.write(json.dumps([None if value is None else str(value) for value in row]) + "\n")
                elif args.debug_output:
                    for row in result:
                        debug_out.write(str(row[0]) + "\n")
                else:
                    result = [element for row in result for element in row]
    finally:
        if debug_out:
            debug_out.close()

    return result


def get_table_checksum_query(table, conn, binary_encoding):

    rowset = conn.exec_driver_sql(
        "select COLUMN_NAME as column_name, column_type as data_type, IS_NULLABLE as is_nullable "
        "from information_schema.columns where table_schema=%s and table_name=%s order by ordinal_position",
        (args.mysql_database, table))

    select = ""
    nullables = []
    first_column = True
    min_date_value = args.min_date_value
    min_datetime_date = args.min_datetime_value
    max_date_value = args.max_date_value
    max_datetime_value = args.max_datetime_value
    for row in rowset.mappings():
        column_name = '`' + row['column_name'].replace('`', '``') + '`'
        data_type = row['data_type']
        is_nullable = row['is_nullable']

        if not first_column:
            select += ","

        if is_nullable == 'YES':
            nullables.append(column_name)
        if data_type.startswith(("datetime", "timestamp")):
            # Strip only fractional zeros. Whole seconds such as 12:00:00 must stay intact.
            value = f"cast({column_name} as char)"
            if data_type.startswith("datetime"):
                value = f"least(greatest({value}, '{min_datetime_date} 00:00:00'), '{max_datetime_value}')"
            select += f"if(locate('.', {value}), trim(trailing '.' from trim(trailing '0' from {value})), {value})"
        elif data_type.startswith("time"):
            select += f"cast({column_name} as char)"
        else:
            if 'date' == data_type:  # Date are converted to Date32 in CH
              # CH date range is not the same as MySQL https://clickhouse.com/docs/en/sql-reference/data-types/date
                select += f"case when {column_name} >='{max_date_value}' then CAST('{max_date_value}' AS {data_type}) else case when {column_name} <= '{min_date_value}' then CAST('{min_date_value}' AS {data_type}) else {column_name} end end"
            else:
                if is_binary_datatype(data_type):
                    binary_encode = "lower(hex(cast(" + \
                        column_name+" as binary)))"
                    if binary_encoding == 'base64':
                        binary_encode = "replace(to_base64(cast(" + \
                            column_name+" as binary)),'\\n','')"
                    select += binary_encode
                else:
                    select += column_name + ""
        first_column = False

    if first_column:
        raise ValueError(f"Missing MySQL table {args.mysql_database}.{table}")
    logging.debug(str(nullables))
    if nullables and not args.json_rows:
        select += ", concat("
        first = True
        for nullable in nullables:
            if not first:
                select += ','
            else:
                first = False
            select += "ISNULL("+nullable+")"
        select += ")"
    return select


def select_table_statements(table, select_query, where):
    schema = args.mysql_database.replace('`', '``')
    table = table.replace('`', '``')
    statements = ['set names utf8mb4']
    limit = " limit " + args.debug_limit if args.debug_limit else ""
    where = where or "1=1"
    if args.debug_output:
        expression = select_query if args.json_rows else f"concat_ws('#',{select_query})"
        statements.append(f"select {expression} from `{schema}`.`{table}` where {where}{limit}")
        return statements

    statements.append(
        """set @md5sum := "", @a := cast(0 as signed), @b:= cast(0 as signed), @c:= cast(0 as signed), @d:=cast(0 as signed)""")

    sql = """
         select
           count(*) as "cnt",
           coalesce(max(a),0) as a,
           coalesce(max(b),0) as b,
	   coalesce(max(c),0) as c,
	   coalesce(max(d),0) as d
         from (
          select @md5sum :=md5( convert(concat_ws('#',{select_query}) using utf8mb4  )) as `hash`,
		   @a:=@a+cast(conv(substring(@md5sum, 1, 8), -16, 10) as signed) as a,
                   @b:=@b+cast(conv(substring(@md5sum, 9, 8), -16, 10) as signed) as b,
		   @c:=@c+cast(conv(substring(@md5sum, 17, 8), -16, 10) as signed) as c,
		   @d:=@d+cast(conv(substring(@md5sum, 25, 8), -16, 10) as signed) as d
           from `{schema}`.`{table}` where {where}
         ) as t;
  """.format(select_query=select_query, schema=schema, table=table, where=where)

    statements.append(sql)
    return statements


def get_tables_from_regexp(conn, tables_regexp):
    if args.no_wc:
        return [tables_regexp]
    return [row[1] for row in get_tables_from_regex(conn, False, args.mysql_database, tables_regexp)]


def calculate_sql_checksum(conn, table, where):
    result = None
    try:
        if args.ignore_tables_regex:
            rex_ignore_tables = re.compile(
                args.ignore_tables_regex, re.IGNORECASE)
            if rex_ignore_tables.match(table):
                logging.info("Ignoring "+table + " due to ignore_regex_tables")
                return None

        select_query = get_table_checksum_query(table, conn, args.binary_encoding)
        statements = select_table_statements(table, select_query, where)
        result = compute_checksum(table, statements, conn)
    finally:
        conn.close()

    return result


def calculate_checksum_single_thread(mysql_table, mysql_user, mysql_password, chunk, pk, where):
    conn = get_mysql_connection(args.mysql_host, mysql_user, mysql_password, args.mysql_port, args.mysql_database)
    _where = "1=1"
    if where:
        _where += f" and ({where})"
    if pk:    
        min_pk = int(chunk['min_pk'])
        max_pk = int(chunk['max_pk'])
        _where = f" {_where} and {pk} between {min_pk} and {max_pk}" 

    result = calculate_sql_checksum(conn, mysql_table, _where)
    return result


def calculate_checksum(mysql_table, mysql_user, mysql_password):
    if args.ignore_tables_regex:
        rex_ignore_tables = re.compile(args.ignore_tables_regex, re.IGNORECASE)
        if rex_ignore_tables.match(mysql_table):
            logging.info("Ignoring "+mysql_table +
                         " due to ignore_regex_tables")
            return
    statements = []

    conn = get_mysql_connection(args.mysql_host, mysql_user, mysql_password, args.mysql_port, args.mysql_database)
    # One writer per debug file prevents rows from interleaving across concurrent chunks.
    pk = mysql_pk_columns(conn, args.mysql_database, mysql_table, is_integer=True) if args.threads_per_table > 1 and not args.debug_output else []
    threads_per_table = 1
    if len(pk) > 0 and args.threads_per_table > 1 :
        pk = pk[0]
        threads_per_table = args.threads_per_table
    else:
        pk = None
        threads_per_table = 1
    where = "1=1"
    if args.where:
        where = f"({args.where})"
    md5_sum = ""
    cnt = -1
    result = []

    # initialize debug output
    if args.debug_output:
        with open(f"out.{mysql_table}.mysql.txt", "w"):
            pass

    with conn, concurrent.futures.ThreadPoolExecutor(max_workers=threads_per_table) as executor:
            futures = []
            for chunk in divide_table_into_even_chunks(conn, mysql_table, args.chunk_size, pk, where): 
                futures.append(executor.submit(
                    calculate_checksum_single_thread, mysql_table, mysql_user, mysql_password, chunk, pk, where))
            for future in concurrent.futures.as_completed(futures):
                result.append(future.result())
                if future.exception() is not None:
                    logging.info(f"{mysql_table}")
                    raise future.exception()
    if args.debug_output:
        # checksum is not output in debug_output mode
        return
    logging.debug(str(result))
    to_add = (0,0,0,0,0)
    for r in result:
       to_add  = (to_add[0]+r[0], to_add[1]+r[1], to_add[2]+r[2], to_add[3]+r[3], to_add[4]+r[4])
    x = list(to_add)
    # print the checksum
    for line in x:
            logging.debug(str(line))
            md5_sum += str(line) + '#'
            if cnt == - 1:
                  cnt = str(line)
    logging.debug(md5_sum)
    m = hashlib.md5()
    m.update(md5_sum.encode('utf-8'))
    logging.info("Checksum for table "+args.mysql_database + "."+mysql_table+" = "+m.hexdigest() + " count "+str(cnt))

# hack to add the user to the logger, which needs it apparently
old_factory = logging.getLogRecordFactory()


def record_factory(*args, **kwargs):
    record = old_factory(*args, **kwargs)
    record.user = "me"
    return record


logging.setLogRecordFactory(record_factory)


def main():

    parser = argparse.ArgumentParser(description='''Compute a ClickHouse compatible checksum.
          ''')
    # Required
    parser.add_argument('--mysql_host', help='MySQL host', default=os.getenv('MYSQL_HOST'), required=not os.getenv('MYSQL_HOST'))
    parser.add_argument('--mysql_user', default=os.getenv('MYSQL_USER'), help='MySQL user', required=False)
    parser.add_argument('--mysql_password',
                        help='MySQL password, discouraged, please use a config file', required=False)
    parser.add_argument('--defaults_file',
                        help='MySQL config file default is ~/.my.cnf', required=False, default='~/.my.cnf')
    parser.add_argument('--mysql_database',
                        help='MySQL database', default=os.getenv('MYSQL_DATABASE'), required=not os.getenv('MYSQL_DATABASE'))
    parser.add_argument('--mysql_port', help='MySQL port',
                        default=os.getenv("MYSQL_PORT", "3306"), type=int, required=False)
    parser.add_argument('--tables_regex', help='table regexp', default='.*')
    parser.add_argument('--tables', nargs='+', help='Exact source table names to export')
    parser.add_argument('--where', help='where clause', required=False)
    parser.add_argument('--order_by', help='order by` clause', required=False)
    parser.add_argument('--ignore_tables_regex',
                        help='Ignore table regexp', required=False)
    parser.add_argument('--no_wc', action='store_true', default=False,
                        help='Use --tables_regex as the table', required=False)
    parser.add_argument('--json_rows', action='store_true', help='Write one JSON array per debug row, retaining NULLs and field boundaries')
    parser.add_argument('--debug_output', action='store_true', default=False,
                        help='Output the raw format to a file called out.txt', required=False)
    parser.add_argument(
        '--debug_limit', help='Limit the debug output in lines', required=False)
    parser.add_argument(
        '--binary_encoding', help='either hex or base64 to encode MySQL binary content', default='hex', required=False)
    parser.add_argument('--min_datetime_value', default='0001-01-01', help='Minimum DateTime64 date')
    parser.add_argument(
        '--min_date_value', help='Minimum Date32/DateTime64 date', default='1900-01-01', required=False)
    parser.add_argument(
        '--max_date_value', help='Maximum Date32/Datetime64 date', default='2299-12-31', required=False)
    parser.add_argument(
            '--max_datetime_value', help='Maximum Datetime64 datetime', default='9999-12-31 23:59:59.999999', required=False)
    parser.add_argument('--debug', dest='debug',
                        action='store_true', default=False)
    parser.add_argument('--exclude_columns', help='columns exclude',
                        nargs='+', default=['_sign', '_version'])
    parser.add_argument('--threads_per_table', type=int,
                        help='number of parallel threads per table', default=1)
    parser.add_argument('--chunk_size', type=int, help='Chunk size', default=10000)
    parser.add_argument('--threads', type=int,
                        help='number of tables in parallel to compute', default=1)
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

    mysql_user = args.mysql_user
    mysql_password = args.mysql_password if args.mysql_password is not None else os.getenv('MYSQL_PASSWORD')

    # check parameters
    if mysql_password is not None:
        if args.mysql_password is not None:
            logging.warning("Using password on the command line is not secure, please specify a config file ")
        if not mysql_user:
            parser.error("--mysql_user must be specified when using a password")
    else:
        config_file = args.defaults_file
        (mysql_user, mysql_password) = resolve_credentials_from_config(config_file)

    try:
        conn = get_mysql_connection(args.mysql_host, mysql_user,
                                mysql_password, args.mysql_port, args.mysql_database)
        with conn:
            tables = args.tables or get_tables_from_regexp(conn, args.tables_regex)
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.threads) as executor:
            futures = []
            future_to_table = {}
            for table in tables:
                future = executor.submit(
                    calculate_checksum, table, mysql_user, mysql_password)
                futures.append(future)
                future_to_table[future] = table
            for future in concurrent.futures.as_completed(futures):
                if future.exception() is not None:
                    logging.error("Exception in table " + future_to_table[future])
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
