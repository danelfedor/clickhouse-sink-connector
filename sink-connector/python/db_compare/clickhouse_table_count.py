"""
#r/ -- ============================================================================
# -- FileName     : clickhouse_table_count
# -- Date         : 
# -- Summary      : calculate a checksum for a clickhouse table 
# -- Credits      : 
# --                
"""
import argparse
import concurrent.futures
import datetime
import hashlib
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


def get_tables_from_regex(conn):
    if args.no_wc:
        return [[args.tables_regex, ""]]

    query = "select name, partition_key from system.tables where database=%(db)s and match(name, %(pattern)s)"
    params = {"db": args.clickhouse_database, "pattern": args.tables_regex}
    if args.include_partitions_regex:
        query += (" and name in (select table from system.parts where database=%(db)s "
                  "and active and match(partition, %(partition)s))")
        params["partition"] = args.include_partitions_regex
    rows, _ = execute_sql(conn, query + " order by 1", params)
    return rows


def calculate_table_count(table, partition_key, clickhouse_user, clickhouse_password):
    if args.ignore_tables_regex:
        rex_ignore_tables = re.compile(args.ignore_tables_regex, re.IGNORECASE)
        if rex_ignore_tables.match(table):
            logging.info("Ignoring "+table + " due to ignore_regex_tables")
            return
    conn = get_connection(clickhouse_user, clickhouse_password)
    try:
        columns, engine = table_metadata(conn, args.clickhouse_database, table)
        _, live = replication_columns(engine, {row[0] for row in columns}, args.sign_column, args.new_rmt)
        predicates = [live] if live else []
        if args.include_partitions_regex:
            predicates.append("_partition_id IN (SELECT partition_id FROM system.parts "
                              "WHERE database=%(db)s AND table=%(table)s "
                              "AND active AND match(partition, %(partition)s))")
        if args.where:
            predicates.append(f"({args.where})")
        sql = f"select count(*) from {qualified_table(args.clickhouse_database, table, engine)}"
        if predicates:
            sql += " where " + " and ".join(predicates)
        if args.include_partitions_regex:
            rows, _ = execute_sql(conn, sql, {"db": args.clickhouse_database, "table": table,
                                               "partition": args.include_partitions_regex})
        else:
            rows, _ = execute_sql(conn, sql)
        logging.info(f"Count for table {args.clickhouse_database}.{table} = {rows[0][0]}")
    finally:
        conn.close()


# hack to add the user to the logger, which needs it apparently
old_factory = logging.getLogRecordFactory()


def record_factory(*args, **kwargs):
    record = old_factory(*args, **kwargs)
    record.user = "me"
    return record


logging.setLogRecordFactory(record_factory)

def main():

    parser = argparse.ArgumentParser(description='''
  Compute the table count using system.tables 

          ''')
    # Required
    parser.add_argument('--clickhouse_host',
                        help='ClickHouse host', required=True)
    parser.add_argument('--clickhouse_user',
                        help='ClickHouse user', required=False)
    parser.add_argument('--clickhouse_password',
                        help='CH password (discouraged option use a configuration file)', required=False, default=None)
    parser.add_argument('--clickhouse_config_file',
                        help='CH config file either xml or yaml, default is ./clickhouse-client.xml', required=False, default='./clickhouse-client.xml')
    parser.add_argument('--clickhouse_database',
                        help='ClickHouse database', required=True)
    parser.add_argument('--clickhouse_port',
                        help='ClickHouse port', default=9000, type=int, required=False)
    parser.add_argument('--secure',
                        help='True or False', type=boolean_option, default=False, required=False)
    parser.add_argument('--sign_column', default=os.getenv('CLICKHOUSE_SIGN_COLUMN'),
                        help='Override the detected marker column, or pass an empty string to disable filtering')
    parser.add_argument('--new_rmt', nargs='?', const=True, type=boolean_option, help='Use 0 for live rows instead of a positive sign')
    parser.add_argument('--tables_regex', help='table regexp', required=True, default='.')
    parser.add_argument('--include_partitions_regex', help='partitions regex', required=False, default=None)
    parser.add_argument('--where', help='where clause', required=False)
    parser.add_argument('--ignore_tables_regex',
                        help='Ignore table regexp', required=False)
    parser.add_argument('--no_wc', action='store_true', default=False,
                        help='Runs wc first to determine the table names from the regex', required=False)
    parser.add_argument('--debug', dest='debug',
                        action='store_true', default=False)
    parser.add_argument('--threads', type=int,
                        help='number of parallel threads', default=1)
    global args
    args = parser.parse_args()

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
              futures.append(executor.submit(calculate_table_count, table[0], table[1], clickhouse_user, clickhouse_password))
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
