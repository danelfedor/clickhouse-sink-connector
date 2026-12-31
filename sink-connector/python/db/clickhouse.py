import argparse
import logging
import os
import re
import warnings
import xml.etree.ElementTree as ET
import yaml
from clickhouse_driver import connect


def clickhouse_connection(host, database='default', user='default',  password='', port=9000,
                          secure=False):
    conn = connect(host=host,
                   user=user,
                   password=password,
                   port=port,
                   database=database,
                   connect_timeout=20,
                   secure=secure
                   )
    return conn


def clickhouse_execute_conn(conn, sql, params=None):
    logging.debug(sql)
    cursor = conn.cursor()
    try:
        cursor.execute(sql, params)
        return cursor.fetchall()
    finally:
        cursor.close()


def execute_sql(conn, strSql, params=None):
    """
    # -- =======================================================================
    # -- Connect to the SQL server and execute the command
    # -- =======================================================================
    """
    logging.debug("SQL="+strSql)
    rowset = None
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter('always')
        rowset = clickhouse_execute_conn(conn, strSql, params)
        rowcount = len(rowset)
    if len(w) > 0:
        logging.warning("SQL warnings : "+str(len(w)))
        logging.warning("first warning : "+str(w[0].message))

    return (rowset, rowcount)


def resolve_credentials_from_config(config_file):
    assert config_file is not None, "A config file --clickhouse_config_file must be passed if --password is not specified"
    assert os.path.isfile(config_file), f"Path {config_file} must exist"
    assert config_file.endswith(".xml") or config_file.endswith(".yml") or config_file.endswith(".yaml"), f"Supported configuration extensions .xml or .yaml or .yml"

    if config_file.endswith(".xml"):
        tree = ET.parse(config_file)
        root = tree.getroot()
        clickhouse_user = root.findtext('user')
        clickhouse_password = root.findtext('password')
    elif config_file.endswith(".yml") or config_file.endswith(".yaml"):
        with open(config_file, 'r') as f:
            valuesYaml = yaml.safe_load(f)
            clickhouse_user = valuesYaml['config']['user']
            clickhouse_password = valuesYaml['config']['password']
    logging.debug("ClickHouse user %s", clickhouse_user)
    return (clickhouse_user, clickhouse_password)


def boolean_option(value):
    if value.lower() in ("true", "1", "yes"):
        return True
    if value.lower() in ("false", "0", "no"):
        return False
    raise argparse.ArgumentTypeError("Expected true or false")


def uses_final(engine):
    return bool(re.match(r"^(?:Replicated)?(?:Replacing|Collapsing)MergeTree\b", engine))


def replication_columns(engine, names, sign_column=None, new_rmt=None, exclude_columns=None):
    """Return connector-owned columns and the predicate for live rows."""
    version = "_version" if uses_final(engine) else None
    marker = None
    deleted = False
    match = re.match(r"(?:Replicated)?ReplacingMergeTree\((?:'[^']*'\s*,\s*'[^']*'\s*,?\s*)?([^)]*)\)", engine)
    if match:
        columns = [part.strip().strip("`") for part in match.group(1).split(",")]
        version = columns[0] or version
        if len(columns) == 2:
            marker = columns[1]
            deleted = True
    collapsing = re.match(r"(?:Replicated)?CollapsingMergeTree\((?:'[^']*'\s*,\s*'[^']*'\s*,\s*)?([^)]+)\)", engine)
    if collapsing:
        marker = collapsing.group(1).strip().strip("`")
    if marker is None and uses_final(engine):
        # A one-argument ReplacingMergeTree may carry a source column called is_deleted.
        # Only the legacy sign column belongs to the connector in this layout.
        candidates = ("_sign",) if match else ("__is_deleted", "is_deleted", "_is_deleted", "_sign")
        marker = next((name for name in candidates if name in names), None)
        deleted = marker != "_sign"
    if sign_column is not None:
        if sign_column != marker:
            deleted = sign_column in ("is_deleted", "_is_deleted", "__is_deleted")
        marker = sign_column
    if new_rmt is not None:
        deleted = new_rmt
    excluded = {name for name in (version, marker) if name}
    if exclude_columns is not None:
        excluded = {item.strip(" []'\"") for value in exclude_columns for item in value.split(",")}
    if marker and marker not in names:
        raise ValueError(f"Missing sign/delete column {marker}")
    if not marker:
        return excluded, ""
    marker = marker.replace("`", "``")
    return excluded, f"`{marker}` = 0" if deleted else f"`{marker}` > 0"


def table_metadata(conn, database, table):
    params = {"database": database, "table": table}
    rows, _ = execute_sql(conn, "select name, type, if(match(type,'Nullable'),1,0), numeric_scale "
                          "from system.columns where database=%(database)s and table=%(table)s order by position", params)
    engines, _ = execute_sql(conn, "select engine_full from system.tables where database=%(database)s and name=%(table)s", params)
    if not rows or not engines:
        raise ValueError(f"Missing ClickHouse table {database}.{table}")
    return rows, engines[0][0]


def qualified_table(database, table, engine):
    name = "`" + database.replace("`", "``") + "`.`" + table.replace("`", "``") + "`"
    return name + " final" if uses_final(engine) else name
