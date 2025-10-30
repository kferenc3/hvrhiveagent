#!python3

################################################################################
# 
# NAME
#     hvrhiveagent.py - HVR Hive agent plugin script
#
# SYNOPSIS
#     as agent
#     python hvrhiveagent.py mode loc chn agrs
#   
# DESCRIPTION
#     This script can be used to send table rows into Hive tables
#
# OPTIONS
#
# ENVIRONMENT VARIABLES
#     The following environment variables are required for correct operation of
#     the agent, or influence the behavior of the agent:
#       
#     HVR_HIVEAGENT_TRACE (optional)
#         Enables tracing of the AgentPlugin
#           0 - No tracing. Only basic information are logged (default)
#           1 - Warnings are logged in addition to level 0
#           2 - Detailed debug level tracing
#
#     HVR_HIVEAGENT_STAGINGDB
#        HVR staging area in HDFS that the database can reach. E.g. hdfs://hostname:port/path
#
#     HVR_HIVEAGENT_DISTKEYS
#         Key-pair values of distribution keys for each table. Tables are separated by ';', keys by ','
#         E.g.: tbl2:key1,key2;tbl2:key1,key2,key3
#
# CHANGE_LOG
#     99/99/2025 FK: Initial release
#
################################################################################
'''
HVR environment variables that can be useful:
    'HVR_AGENT_BEGIN_TSTAMP', 
	'HVR_BASE_NAMES'
	'HVR_COL_NAMES': <tables delimited by :, cols delimited by ,>, 
	'HVR_COL_NAMES_BASE'
	'HVR_CONFIG'
	'HVR_DAEMON'
	'HVR_FILE_LOC': 'hdfs://63.178.166.42:9000/data/hvr', 
	'HVR_HOME'
	'HVR_HUB'
	'HVR_JOB_NAME'
	'HVR_JOB_RETRIES'
	'HVR_LOC_STATEDIR'
	'HVR_SCHED_PID'
	'HVR_SCHED_SESS_TIMEO'
	'HVR_TBL_KEYS'
	'HVR_TBL_KEYS_BASE'
	'HVR_TBL_NAMES'
	'HVR_TMP'
	'HVR_VERSION'
'''

import os
import sys
import requests
import pyarrow.fs as fs
from pyhive import hive
import logging
import time
import json
import csv
import re
import posixpath
from urllib import parse
from dotenv import load_dotenv
from typing import Dict, Tuple

load_dotenv()
#############################
# Logging configuration
LOGGER = logging.getLogger("hvrhiveagent")
formatter = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(lineno)d - %(message)s ")
LOG_LEVELS = {
        0: "INFO",                    # Logging disabled
        1: "WARNING",
        2: "DEBUG",
    }
console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)
LOGGER.addHandler(console_handler)
LOGGER.setLevel(logging.INFO)
#############################

#############################
# These are temporary until development
HIVE_HOST = os.environ.get("HIVE_HOST", '')
HIVE_DB   = os.environ.get("HIVE_DB", '')
HIVE_USER = os.environ.get("HIVE_USER", '')
#############################

VERSION = "0.1"
DELTA_BURST_SUFFIX     = "__bur"
UNMANAGED_BURST_SUFFIX = "__umb"

class FileOps:
    CHECK       = 0x01
    DELETE      = 0x02
    CLEANUP     = 0x04

DEFAULT_FILEOPS = (FileOps.CHECK | FileOps.DELETE)
ALL_FILEOPS = (FileOps.CHECK | FileOps.DELETE | FileOps.CLEANUP)

class RefreshOptions:
    num_slices = None
    slice_num = None
    slices_done = 0
    job_name = None
    source_loc = None
    lock_file = None
    lock_fd = -1
    done_file = None

class Options:
    hvr_home = ''
    hvr_config = ''
    hvr_tmp = '/tmp'
    hub = ''
    hvr_opts = []
    mode = ''
    channel = ''
    location = ''
    trace = 0
    database = None
    hive_host = ''
    hive_port = 10000
    hive_user = ''
    hdfs_host = ''
    hdfs_port = 9000
    staging_hvr = ''
    staging_db = ''
    distribution_keys = ''
    files = ''
    #locgroup = ''
    #agent_env = {}
    #dsn = None
    #connect_string = None
    #connect_timeout = 0
    #channel_export = ''
    #hvr_repo = False
    #url = ''
    #resource = ''
    #container = ''
    #directory = ''
    #folder = ''
    #access_id = ''
    #secret_key = ''
    #region = ''
    #adapt_add_cols = False
    #auto_optimize = True
    #bool_to_bool = False
    #burst_external_loc = ''
    #context = ''
    #delimiter = ','
    #downshift_name = False
    #downshift_target = False
    #external_loc = ''
    #file_format = 'csv'
    #file_pattern = []
    #filestore_ops = DEFAULT_FILEOPS
    #ignore_columns = []
    #incremental_load = False
    #insert_after_merge_dels_and_upds = False
    #isdeleted = 'is_deleted'
    #line_separator = ''
    #load_burst_delay = None
    #merge_delay = None
    #merge_timekey_changes = False
    #multidelete_map = {}
    #no_isdeleted_on_target = True
    #no_optype_on_target = True
    #number_to_integer = False
    #optype = 'op_type'
    #other_files_in_loc = []
    #parallel_count = 0
    #partition_columns = {}
    #process_truncate= []
    #recreate_tables_on_refresh = False
    #refresh_restrict = ''
    #set_tblproperties = 'delta.autoOptimize.optimizeWrite = true, delta.autoOptimize.autoCompact = true'
    #skip_tables= []
    #softdelete_nokey= []
    #softdelete_nokey_mode= 0
    #target_is_timekey = False
    #target_names = {}
    #tblname_in_file_pattern = -1
    #truncate_target_on_refresh = True
    #unmanaged_burst = False
    #use_wasb = False
    #verify_ssl = True

class Connections:
    hvr6 = None
    odbc = None
    cursor = None
    s3_client = None
    s3_resource = None
    azstore_service = None

class Client:
    
    username: str
    password: str
    uri: str
    bearer_token: str = None
    bearer_token_valid_until: int = 0
    verify_ssl: bool = True

    def __init__(self, uri=None, username=None, password=None, verify_ssl=True):
        self.username = username
        self.password = password
        self.uri = uri
        self.verify_ssl = verify_ssl

    def login(self):
        self.login_token()
        return None  # do not leak the token

    def header_nonauth(self):
        return {"Content-type": "application/json", "Accept": "application/json"}

    def header_auth(self, bearer_token):
        return {
            "Content-type": "application/json",
            "Accept": "application/json",
            "Authorization": "bearer " + bearer_token,
        }

    def login_token(self):
        # ToDo - use refresh token if possible
        if self.bearer_token_valid_until < time.time():
            try:
                rq = requests.post(
                    self.uri + "/auth/v1/password",
                    data=json.dumps(
                        {
                            "username": self.username,
                            "password": self.password,
                            "refresh": "token",
                        }
                    ),
                    headers=self.header_nonauth(),
                    verify=self.verify_ssl
                )
                if rq.ok:
                    self.bearer_token = rq.json()["access_token"]
                    # Force renew 60 seconds before expiry
                    self.bearer_token_valid_until = time.time() + (
                        rq.json()["expires_in"] - 60
                    )
                    return self.bearer_token

            except Exception as e:
                raise ConnectionError(
                    message="Cannot login: " + str(e)
                )

        else:
            return self.bearer_token

    def get(self, path, query, headers, payload, is_json):
        headers.update(self.header_auth(self.login_token()))
        
        rq = requests.get(
            self.uri + path,
            params=query,
            data=json.dumps(payload),
            headers=headers,
            verify=self.verify_ssl
        )

        if rq.ok:
            if rq.text and is_json:
                return rq.json()
            elif rq.text:
                return rq.text
            else:
                return None

def hdfs_connect(host, port, user):
    hdfs = fs.HadoopFileSystem(host=host, port=port, user=user)
    return hdfs

def hive_connect(host, port, user, database):
    conn = hive.Connection(host=host, port=port, username=user, database=database)
    return conn

def process_args(argv):
    options = Options()
    if len(argv) < 4:
        print("Usage: hvrhiveagent.py mode loc chn [agrs]")
        sys.exit(1)

    options.mode     = argv[1]
    options.channel  = argv[2]
    options.location = argv[3]
    options.hvr_opts = argv[4:]

    # Read HVR environment variables
    options.hvr_home   = os.getenv('HVR_HOME', '')
    options.hvr_config = os.getenv('HVR_CONFIG', '')
    options.hvr_tmp    = os.getenv('HVR_TMP', '/tmp')
    options.hub        = os.getenv('HVR_HUB', '')
    options.files      = os.getenv('HVR_FILE_NAMES', '').split(':')
    options.database   = os.getenv('HIVE_DB', '')
    options.hive_host  = os.getenv('HIVE_HOST', '')
    options.hive_port  = int(os.getenv('HIVE_PORT', '10000'))
    options.hive_user  = os.getenv('HIVE_USER', '')
    options.hdfs_host  = os.getenv('HDFS_HOST', '')
    options.hdfs_port  = int(os.getenv('HDFS_PORT', '9000'))
    options.trace = int(os.getenv('HVR_HIVEAGENT_TRACE', '0'))
    options.staging_hvr = os.getenv('HVR_HIVEAGENT_STAGINGHVR', '')
    options.staging_db  = os.getenv('HVR_HIVEAGENT_STAGINGDB', '')
    options.distribution_keys = os.getenv('HVR_HIVEAGENT_DISTKEYS', '')
    if options.trace < 0 or options.trace > 2:
        options.trace = 0
        LOGGER.info("Invalid HVR_HIVEAGENT_TRACE value, using 0 (no tracing)")
    LOGGER.setLevel(LOG_LEVELS.get(options.trace, "DEBUG"))

    return options

def create_table(tbl: str, client: Client, burst: bool = False, internal: bool = False) -> Tuple[Dict[str, str], str, str]:
    if not internal and not burst:
        suffix = "__x"
    elif internal and not burst:
        suffix = ""
    elif not internal and burst:
        suffix = "__bx"
    elif internal and burst:
        suffix = "__b"
    tbl_name = f"{tbl}{suffix}"
    crt_start = "EXTERNAL " if not internal else ""
    crt_stmt = f"CREATE {crt_start}TABLE {tbl_name} (\n"
    if not internal:
        col_dict = generate_column_dict(tbl, 'external', client, burst)
        crt_end = ")\nROW FORMAT SERDE \n 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'\nWITH SERDEPROPERTIES ("
        serde_props, tbl_props = get_csv_format(client)
        crt_end += f"\n  {serde_props})\nSTORED AS TEXTFILE LOCATION '{options.staging_db}/{tbl}/'\nTBLPROPERTIES (\n    {tbl_props})"
    else:
        col_dict = generate_column_dict(tbl, 'internal', client, burst)
        if options.distribution_keys != '':
            dist_keys = ''
            dist_key_list = options.distribution_keys.split(';')
            for tbl_keys in dist_key_list:
                d_tbl, keys = tbl_keys.split(':')
                if d_tbl == tbl:
                    dist_keys = keys.split(',')
            if dist_keys != '':
                crt_end = f")\nCLUSTERED BY ("
                for key in dist_keys:
                    crt_end += f"`{key}`, "
                crt_end = crt_end.rstrip(", ") + ")\n"
            else:
                LOGGER.warning(f"No distribution keys found for table {tbl}, clustering by first column")
                first_key = list(col_dict.keys())[0]
                crt_end = f")\nCLUSTERED BY (`{first_key}`)\n"
        #TODO: make number of buckets configurable - using 1 as that is the default in HVR5 as well
        crt_end += f"INTO 1 BUCKETS STORED AS ORC TBLPROPERTIES ('transactional'='true')"
    for key, val in col_dict.items():
        crt_stmt += f"`{key}` {val}, \n"
    crt_stmt = crt_stmt.rstrip(", \n") + crt_end

    return col_dict, tbl_name, crt_stmt

def insert_data(src_tbl: str, tgt_tbl: str, src_cols: dict, tgt_cols: dict):
    #TODO error handling, making sure there are matching columns
    cols_for_insert = ", ".join([col for col in src_cols.keys() if col in tgt_cols.keys()])
    insert_stmt = f"INSERT INTO `{tgt_tbl}` SELECT {cols_for_insert} from {src_tbl}"
    
    return insert_stmt

def get_csv_format(client):

    default_separator = ","
    default_lineterminator = "\\n"
    default_escapechar = "\\" * 2
    default_nullstr = "\\" * 2 + "N"
    escaping_dict = {
        "\\": "\\" * 2,      # backslash → two backslashes
        "\n": "\\n",
        "\r": "\\r",
        "\r\n": "\\r\\n",
        "\\N": "\\\\" * 2 + "N",
    }
    resp = client.get(
        "/api/latest/hubs/{hub}/definition/channels/{channel}/actions".format(
            hub=options.hub, channel=options.channel), 
            {"action_type": "FileFormat"}, {}, None, True
    )
    
    for action in resp:
        if 'HeaderLine' in action['params'].keys():
            tbl_props = f"'skip.header.line.count' = '{action['params']['HeaderLine']}'"
        else:
            tbl_props = f"'skip.header.line.count' = '0'" # If not set we assume no header line
        if 'EscapeCharacter' in action['params'].keys():
            escape_char = action['params']['EscapeCharacter'].encode('unicode_escape').decode('ascii')
            if escape_char in escaping_dict:
                escape_char = escaping_dict[escape_char].encode('unicode_escape').decode('ascii')
        else:
            escape_char = default_escapechar.encode('unicode_escape').decode('ascii')
        if 'FieldSeparator' in action['params'].keys():
            field_separator = action['params']['FieldSeparator'].encode('unicode_escape').decode('ascii')
        else:
            field_separator = default_separator.encode('unicode_escape').decode('ascii')
        if 'LineSeparator' in action['params'].keys():
            line_separator = action['params']['LineSeparator'].encode('unicode_escape').decode('ascii')
            if line_separator in escaping_dict:
                line_separator = escaping_dict[line_separator].encode('unicode_escape').decode('ascii')
        else:
            line_separator = default_lineterminator.encode('unicode_escape').decode('ascii')
        if 'NullRepresentation' in action['params'].keys():
            nullstr = action['params']['NullRepresentation'].encode('unicode_escape').decode('ascii')
            if nullstr in escaping_dict:
                nullstr = escaping_dict[nullstr].encode('unicode_escape').decode('ascii')
        else:
            nullstr = default_nullstr

    serde_props = f"'field.delim'='{field_separator}',\n 'line.delim'='{line_separator}',\n 'escape.delim'='{escape_char}',\n 'serialization.null.format'='{nullstr}',\n 'hive.lazysimple.extended_boolean_literal'='true'"

    return serde_props, tbl_props

def generate_column_dict(tbl_name: str, type: str, client: Client, burst: bool = False) -> dict:
    column_dict = {}
    resp = client.get(
        "/api/latest/hubs/{hub}/definition/channels/{channel}/tables/{table}/cols".format(
            hub=options.hub, channel=options.channel, table=tbl_name), 
            {}, {}, None, True
    )
    for col in resp:
        column_dict[col] = convert_datatypes(resp[col]['data_type'], resp[col]['attributes'])
        if type != 'external':
            if not resp[col]['attributes']['nullable']:
                column_dict[col] += " NOT NULL"

    if not burst and type == 'internal':
        pass
    else:
        #TODO metadata column custom naming, additional columns parsed from perository col properties
        column_dict['hvr_change_op'] = "int"
        column_dict['hvr_change_sequence'] = "varchar(45)"
        column_dict['hvr_change_time'] = "timestamp" if type=='internal' else "varchar(50)"

    return column_dict

def convert_datatypes(dtype, attrs):
    if dtype == 'number':
        precision = attrs.get('precision', None)
        scale = attrs.get('scale', None)
        if scale and precision:
            return f"decimal({precision},{scale})"
        elif precision:
            if precision <= 9:
                return "int"
            elif precision <= 18:
                return "bigint"
            else:
                return f"decimal({precision},0)"
        else:
            return "double"
    elif dtype == 'varchar2':
        bytelen = attrs.get('bytelen', 255)
        charlen = attrs.get('charlen', None)
        length = charlen if charlen else bytelen
        if length:
            return f"varchar({length})"
        else:
            return "varchar(255)"
    elif dtype.startswith('char'):
        bytelen = attrs.get('bytelen', 10)
        charlen = attrs.get('charlen', None)
        length = charlen if charlen else bytelen
        if length:
            if length > 1000:
                return f"varchar({length})"
            else:
                return f"char({length})"
        else:
            return "char(10)"
    elif dtype.startswith('date'):
        return "timestamp"

def archive_files(tbl):
    """
    Move the files listed in options.files into {options.staging_hvr}/_hvr_archive.
    Creates the archive directory (and any necessary parents) when missing.
    """
    if not options.staging_hvr:
        raise ValueError("options.staging_hvr must be set before archiving files")

    if not options.files:
        LOGGER.debug("No files provided in options.files; nothing to archive")
        return

    hdfs = hdfs_connect(
        options.hdfs_host,
        options.hdfs_port,
        options.hive_user
    )

    parsed_root = parse.urlparse(options.staging_hvr)
    if parsed_root.scheme == 'hdfs' and parsed_root.netloc:
        staging_root = parsed_root.path or '/'
    archive_root = f"{staging_root}/_hvr_archive"
    hdfs.create_dir(archive_root, recursive=True)

    for raw_path in options.files:
        if tbl in raw_path:
            file_path = raw_path.strip()
        else:
            file_path = None
        if not file_path:
            continue

        # Treat bare filenames as relative to the staging root.
        if file_path.startswith("hdfs://") or file_path.startswith("/"):
            src_path = file_path
        else:
            src_path = f"{staging_root}/{file_path.lstrip('/')}"

        
        info = hdfs.get_file_info(src_path)
        if info.type != fs.FileType.File:
            LOGGER.warning("Skipping %s; expected a file but found %s", src_path, info.type)
            continue

        if src_path.startswith(staging_root + "/"):
            rel_path = src_path[len(staging_root) + 1 :]
        else:
            rel_path = posixpath.basename(src_path)

        dest_path = f"{archive_root}/{rel_path}"
        dest_parent = posixpath.dirname(dest_path)
        if dest_parent:
            hdfs.create_dir(dest_parent, recursive=True)

        LOGGER.debug("Archiving %s to %s", src_path, dest_path)
        hdfs.move(src_path, dest_path)

def table_exists(cur, database, table_name):
    cur.execute(f"SHOW TABLES in `{database}` LIKE '{table_name}'")
    return cur.fetchone() is not None

def describe_table(cur, database, table_name):
    cur.execute(f"DESCRIBE `{database}`.`{table_name}`")
    cols = {}
    for name, data_type, *_ in cur.fetchall():
        if name and name != "# col_name":
            cols[name] = data_type
    return cols

def merge_data(src_tbl: str, tgt_tbl: str, src_cols: dict, tgt_cols: dict, cur: hive.Connection.cursor):
    '''
    DELETE 
    {  0, 'd', "del",         "delete" },
    {  3, 'u', "updbefkey",   "before key update" },
    {  4, 'u', "updbefnkey",  "before update" },
    { 10, 'd', "resdel",       "resilient delete" },
    { 13, 'u', "resupdbefkey", "resilient before key update" },
    { 20, 'd', "delpoor",       "poor delete" },
    { 30, 'd', "resdelpoor",       "resilient poor delete" },

    INSERT
    {  1, 'i', "ins",         "insert" },
    {  2, 'u', "upd",         "update" },
    { 21, 'i', "inspoor",       "poor insert" },
    { 22, 'u', "updpoor",       "poor update" },
    { 11, 'i', "resins",       "resilient insert" },
    { 12, 'u', "resupd",       "resilient update" },
    { 31, 'i', "resinspoor",       "resilient poor insert" },
    { 32, 'u', "resupdpoor",       "resilient poor update" },
    { 41, 'i', "insrich", "enriched insert" },
    { 42, 'u', "updrich", "enriched update" },
    { 51, 'i', "resinsrich", "resilient enriched insert" },
    { 52, 'u', "resupdrich", "resilient enriched update" }

    TRUNCATE
    {  5, 't', "trunc",       "truncate" },    
    '''
    cols_for_insert = [col for col in src_cols.keys() if col in tgt_cols.keys()]
    merge_cols = f""
    for i, col in enumerate(cols_for_insert):
        merge_cols+= f"bas_.`{col}` = bur_.`{col}` AND "
    cur.execute(f"SELECT COUNT(*) FROM {options.database}.`{src_tbl}` WHERE `hvr_change_op` in (0, 10, 20, 30)")
    dels = cur.fetchone()[0]
    cur.execute(f"SELECT COUNT(*) FROM {options.database}.`{src_tbl}` WHERE `hvr_change_op` in (3, 4, 13)")
    bef_upd = cur.fetchone()[0]
    cur.execute(f"SELECT COUNT(*) FROM {options.database}.`{src_tbl}` WHERE `hvr_change_op` in (1, 21, 11, 31, 41, 51)")
    ins = cur.fetchone()[0]
    cur.execute(f"SELECT COUNT(*) FROM {options.database}.`{src_tbl}` WHERE `hvr_change_op` in (2, 22, 12, 32, 42, 52)")
    aft_upd = cur.fetchone()[0]
    cur.execute(f"SELECT COUNT(*) FROM {options.database}.`{src_tbl}` WHERE `hvr_change_op`=5")
    truncates = cur.fetchone()[0]

    #Temporary
    cur.execute("SET hive.auto.convert.join=false")
    cur.execute("SET hive.auto.convert.join.noconditionaltask=false")

    cur.execute(f"MERGE INTO {tgt_tbl} AS bas_ USING `{src_tbl}` AS bur_ ON ( {merge_cols}bur_.`hvr_change_op` in (0,3,4,10,13,20,30)) WHEN MATCHED THEN DELETE")
    LOGGER.info(f"Integrated {dels+bef_upd} delete(s) for the table `{tgt_tbl}` ({dels} delete(s) and {bef_upd} before update(s))")
    cur.execute(f"INSERT INTO {tgt_tbl} SELECT {', '.join(cols_for_insert)} FROM `{src_tbl}` WHERE `hvr_change_op` in (1, 21, 11, 31, 41, 51, 2, 22, 12, 32, 42, 52)")
    LOGGER.info(f"Integrated {ins+aft_upd} insert(s) for the table `{tgt_tbl}` ({ins} insert(s) and {aft_upd} after update(s))")
    if truncates > 0:
        cur.execute(f"TRUNCATE TABLE `{tgt_tbl}`")
        LOGGER.info(f"Integrated {truncates} truncate for the table `{tgt_tbl}`.")
    
    cur.execute(f"TRUNCATE TABLE `{src_tbl}`")
    LOGGER.debug(f"Truncated burst table `{src_tbl}`")

def main():
    
    client = Client(
        uri="https://localhost:4341",
        username="ldpadmin",
        password=os.environ.get("HVR_HUB_PWD", ""),
        verify_ssl=False
    )
    conn = hive_connect(host=HIVE_HOST, port=10000, user=HIVE_USER, database=HIVE_DB)
    LOGGER.debug(f"Connected to Hive at {HIVE_HOST}:{10000}, database: {HIVE_DB} as user: {HIVE_USER}")
    cur  = conn.cursor()
    if options.mode == 'refr_write_end':
        LOGGER.info("Refresh into HDFS successful.")
        if os.getenv('HVR_TBL_NAMES', '') == '':
            LOGGER.debug("No tables to process this cycle")
            return
        else:
            tbls = os.getenv('HVR_TBL_NAMES', '').split(':')
            LOGGER.info(f"Table(s) to process: {tbls}")
            LOGGER.debug(f"Column names: {os.getenv('HVR_COL_NAMES', '')}")
            cols = os.getenv('HVR_COL_NAMES', '').split(':')
            if os.getenv('HVR_FILE_LOC', '') != '':
                options.staging_hvr = os.getenv('HVR_FILE_LOC', '')
                LOGGER.debug(f"Staging HVR location set to: {options.staging_hvr}")
            LOGGER.debug(f"File names: {os.getenv('HVR_FILE_NAMES', '')}")
            
            for tbl in tbls:
                LOGGER.info(f"Processing table: {tbl}")
                column_dict_ext, ext_tbl_nm, create_stmt_ext = create_table(tbl, client, burst=False, internal=False)
                if len(cols[tbls.index(tbl)].split(',')) != len(column_dict_ext.keys()):
                    LOGGER.error(f"Number of columns for table {tbl} do not match the repository definition")
                    raise ValueError("Column count mismatch")
                LOGGER.info(f"Dropping external table {ext_tbl_nm} if exists")
                cur.execute(f'''DROP TABLE IF EXISTS `{options.database}`.`{ext_tbl_nm}`''')
                LOGGER.debug(f"Dropped table {ext_tbl_nm}")
                LOGGER.info(f"Creating external table for {tbl}")
                LOGGER.debug(f"Create statement:\n{create_stmt_ext}")
                cur.execute(create_stmt_ext)
                LOGGER.info(f"Created external table {ext_tbl_nm}")
                column_dict_int, int_tbl_nm, create_stmt_int = create_table(tbl, client, burst=False, internal=True)
                LOGGER.info(f"Dropping internal table {int_tbl_nm} if exists")
                cur.execute(f'''DROP TABLE IF EXISTS `{options.database}`.`{int_tbl_nm}`''')
                LOGGER.debug(f"Dropped table {int_tbl_nm}")
                LOGGER.info(f"Creating internal table for {tbl}")
                LOGGER.debug(f"Create statement:\n{create_stmt_int}")
                cur.execute(create_stmt_int)
                LOGGER.info(f"Created internal table {int_tbl_nm}")
                cur.execute(insert_data(ext_tbl_nm, int_tbl_nm, column_dict_ext, column_dict_int, client))
                LOGGER.info(f"Data inserted into '{int_tbl_nm}'")
                LOGGER.info(f"Archiving files on HDFS")
                archive_files(tbl)

    if options.mode == 'integ_end':
        LOGGER.info("Integrate into HDFS successful")
        # Tables to process this cycle
        if os.getenv('HVR_TBL_NAMES', '') == '':
            LOGGER.debug("No tables to process this cycle")
            return
        else:
            tbls = os.getenv('HVR_TBL_NAMES', '').split(':')
            LOGGER.info(f"Table(s) to process: {tbls}")
            LOGGER.debug(f"Column names: {os.getenv('HVR_COL_NAMES', '')}")
            cols = os.getenv('HVR_COL_NAMES', '').split(':')
            if os.getenv('HVR_FILE_LOC', '') != '':
                options.staging_hvr = os.getenv('HVR_FILE_LOC', '')
                LOGGER.debug(f"Staging HVR location set to: {options.staging_hvr}")
            LOGGER.debug(f"File names: {os.getenv('HVR_FILE_NAMES', '')}")
            
            for tbl in tbls:
                LOGGER.info(f"Processing table: {tbl}")
                column_dict_ext, ext_tbl_nm, create_stmt_ext = create_table(tbl, client, burst=True, internal=False)
                if len(cols[tbls.index(tbl)].split(',')) != len(column_dict_ext.keys()):
                    LOGGER.error(f"Number of columns for table {tbl} do not match the repository definition")
                    raise ValueError("Column count mismatch")
                if table_exists(cur, options.database, ext_tbl_nm):
                    db_cols = describe_table(cur, options.database, ext_tbl_nm)
                    for col, dtype in db_cols.items():
                        if col in column_dict_ext.keys():
                            if dtype == column_dict_ext[col]:
                                continue
                            else:
                                LOGGER.info(f"Dropping external table {ext_tbl_nm} due to data type mismatch")
                                cur.execute(f'''DROP TABLE IF EXISTS `{options.database}`.`{ext_tbl_nm}`''')
                                LOGGER.debug(f"Dropped table {ext_tbl_nm}")
                                LOGGER.info(f"Creating external table for {tbl}")
                                LOGGER.debug(f"Create statement:\n{create_stmt_ext}")
                                cur.execute(create_stmt_ext)
                                LOGGER.info(f"Created external table {ext_tbl_nm}")
                        else:
                            LOGGER.info(f"Dropping external table {ext_tbl_nm} due to column mismatch")
                            cur.execute(f'''DROP TABLE IF EXISTS `{options.database}`.`{ext_tbl_nm}`''')
                            LOGGER.debug(f"Dropped table {ext_tbl_nm}")
                            LOGGER.info(f"Creating external table for {tbl}")
                            LOGGER.debug(f"Create statement:\n{create_stmt_ext}")
                            cur.execute(create_stmt_ext)
                            LOGGER.info(f"Created external table {ext_tbl_nm}")
                else:
                    LOGGER.info(f"Creating external table for {tbl}")
                    LOGGER.debug(f"Create statement:\n{create_stmt_ext}")
                    cur.execute(create_stmt_ext)
                    LOGGER.info(f"Created external table {ext_tbl_nm}")

                column_dict_int, int_tbl_nm, create_stmt_int = create_table(tbl, client, burst=True, internal=True)
                if table_exists(cur, options.database, int_tbl_nm):
                    db_cols = describe_table(cur, options.database, int_tbl_nm)
                    for col, dtype in db_cols.items():
                        if col in column_dict_int.keys():
                            if dtype == column_dict_int[col]:
                                continue
                            else:
                                LOGGER.info(f"Dropping internal table {int_tbl_nm} due to data type mismatch")
                                cur.execute(f'''DROP TABLE IF EXISTS `{options.database}`.`{int_tbl_nm}`''')
                                LOGGER.debug(f"Dropped table {int_tbl_nm}")
                                LOGGER.info(f"Creating internal table for {tbl}")
                                LOGGER.debug(f"Create statement:\n{create_stmt_int}")
                                cur.execute(create_stmt_int)
                                LOGGER.info(f"Created internal table {int_tbl_nm}")
                        else:
                            LOGGER.info(f"Dropping internal table {int_tbl_nm} due to column mismatch")
                            cur.execute(f'''DROP TABLE IF EXISTS `{options.database}`.`{int_tbl_nm}`''')
                            LOGGER.debug(f"Dropped table {ext_tbl_nm}")
                            LOGGER.info(f"Creating internal table for {tbl}")
                            LOGGER.debug(f"Create statement:\n{create_stmt_int}")
                            cur.execute(create_stmt_int)
                            LOGGER.info(f"Created internal table {int_tbl_nm}")
                else:    
                    LOGGER.info(f"Creating internal table for {tbl}")
                    LOGGER.debug(f"Create statement:\n{create_stmt_int}")
                    cur.execute(create_stmt_int)
                    LOGGER.info(f"Created internal table {int_tbl_nm}")
                #cur.execute(insert_data(ext_tbl_nm, int_tbl_nm, column_dict_ext, column_dict_int))
                LOGGER.info(f"Data inserted into '{int_tbl_nm}'")
                LOGGER.info(f"Merging data from {int_tbl_nm} into {tbl}")
                if not table_exists(cur, options.database, tbl):
                    raise ValueError(f"Target base table {tbl} doesn't exist.")
                base_cols = describe_table(cur, options.database, tbl)
                merge_data(int_tbl_nm, tbl, column_dict_int, base_cols, cur)
                LOGGER.info(f"Archiving files on HDFS")
                archive_files(tbl)
    
    cur.close()
    conn.close()

    # These set of statements are ran by HVR 5 as well when creating ACID tables
    # cur.execute('''SET hive.support.concurrency=true''')
    # cur.execute('''SET hive.exec.dynamic.partition.mode=nonstrict''')
    # cur.execute('''SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager''')
    # cur.execute('''SET hive.lazysimple.extended_boolean_literal=true''')
    # cur.execute('''DROP TABLE IF EXISTS `default`.`district`''')
    # print("Dropped table district if existed")
    # cur.execute(
    #     '''
    #         CREATE TABLE `default`.`district` ( `d_id` int, 
    #         `d_w_id` int, 
    #         `d_ytd` decimal(12,2), 
    #         `d_tax` decimal(4,4), 
    #         `d_next_o_id` decimal(38,4), 
    #         `d_name` varchar(40), 
    #         `d_street_1` varchar(80), 
    #         `d_street_2` varchar(80), 
    #         `d_city` varchar(80), 
    #         `d_state` char(8), 
    #         `d_zip` char(36)) \
    #         CLUSTERED BY (`d_id`) \
    #         INTO 1 BUCKETS STORED AS orc TBLPROPERTIES ('transactional'='true')
    #     ''')
    
    # cur.execute('''DROP TABLE IF EXISTS `default`.`district__x`''')
    # print("Dropped table district__x if existed")
    # cur.execute(create_str)
    # print(f"Created table district__x")
    # cur.execute(
    #     '''
    #         CREATE EXTERNAL TABLE `district__x` ( 
    #         `d_id` int, 
    #         `d_w_id` int, 
    #         `d_ytd` decimal(12,2), 
    #         `d_tax` decimal(4,4), 
    #         `d_next_o_id` decimal(38,4), 
    #         `d_name` varchar(10), 
    #         `d_street_1` varchar(20), 
    #         `d_street_2` varchar(20), 
    #         `d_city` varchar(20), 
    #         `d_state` char(2), 
    #         `d_zip` char(9) ) 
    #         ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' 
    #         WITH SERDEPROPERTIES (
    #                 "field.delim"=",",
    #                 "line.delim"="\\n",
    #                 "escape.delim"="\\\\",
    #                 "serialization.null.format"="\\\\N",
    #                 "hive.lazysimple.extended_boolean_literal"="true"
    #                 )   
    #         STORED AS TEXTFILE  LOCATION 'hdfs://localhost:9000/data/hvr/postgres/hivechn/hive/district/' 
    #     ''')
    #print(f"Created table {TBL}")
    # # Moves (or copies, depending on HDFS permissions) the file into the table's storage location
    # cur.execute(f"LOAD DATA INPATH '{CSV_FILE}' INTO TABLE {TBL}")
    # print(f"Loaded data from {CSV_FILE} into table {TBL}")
    #cur.execute(f"SELECT COUNT(*) FROM {TBL}")
    #row_count = cur.fetchone()[0]
    #print(f"Table {TBL} has {row_count} rows")
    #cur.close()
    #conn.close()

if __name__ == "__main__":
    options = process_args(sys.argv)
    main()

# Notes:
'''
1. Parse runtime arguments ➜ derive list of tables to process this cycle.
  • Validate the list is non-empty and contains fully-qualified names (schema.tbl) to avoid collisions.
2. Fetch current metadata for each table from the HVR catalogs (hvr_column, hvr_table) or another trusted repository.
  • Capture datatype, nullable flag, replication key, and (if target is distributed) the distribution key – you’ll need all of them when you (re)create burst.
3. Derive the burst‐table name (table*b) and check existence in the target DB. HVR always uses the suffix “*b” for staging tables [Objects-inside-DB-locations].
4. If the burst does not exist:
  • CREATE it with the exact column list, data types, replication key, and the same distribution key as the base table. Omitting the distribution key is the #1 cause of mis-aligned merges in clustered targets [Keys-concepts].
5. If the burst exists:
  • Compare column list and keys (PK/RK & distribution).
  • If any drift is detected, DROP + CREATE the burst (HVR’s Integrate job does this automatically when /Recreate context is enabled, your plugin must emulate that).
6. Grant or validate DML privileges on the burst table for the integrating user. Several targets (Redshift, Teradata) require extra CREATE MACRO or BULK INSERT grants before the load starts.
7. Copy or move source files from the integrate directory into a staging area that is visible to the target database bulk-loader (S3 bucket for Redshift, BQ GCS-temp, etc.).
  • Do a quick schema check on the files (header row, field count) before the load to fail fast.
8. Bulk-load those files into the burst table.
  • For very large loads split by size so you stay below single-file limits (e.g., 6 GB for Snowflake COPY).
  • Commit frequency is usually “TABLE” or “CYCLE” to match Integrate /BurstCommitFrequency.
9. SET-WISE MERGE (UPSERT) from burst into the base table.
  • Wrap in a transaction; include UPDATE + INSERT path.
  • Catch affected-row count mismatches (F_JT1478 etc.) and log them.
10. TRUNCATE the burst table. Do not DROP it unless you recreated DDL earlier; keeping it avoids lock-manager churn on the next cycle.
11. If you recreated base tables (AdaptDDL scenario) run ANALYZE / OPTIMIZE so the next queries use fresh stats.
12. House-keeping:
  • Optionally purge or archive processed files.
  • Write audit row: table, rows-loaded, rows-merged, duration, warnings.
  • Emit metric so the hub’s statistics dashboard stays green.
Common pitfalls this list prevents
• Mis-matched distribution keys – updates inside MERGE hit the wrong slice and crawl or fail.
• Forgotten grants – bulk loader throws “permission denied” half way through.
• Lock escalation when you DROP burst every cycle.
• Row-count drift not caught (F_JT1478) because you didn’t compare affected-rows.
• Schema drift that silently breaks the next cycle.

Notes:
- password management - first .env file
- F_JV050E: Java installation error
- F_JG3593: ClassNotFoundException HADOOP
- F_JG0B09: Error writing to DB staging
'''