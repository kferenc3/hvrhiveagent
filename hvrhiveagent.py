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
from dotenv import load_dotenv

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
    if len(argv) < 5:
        print("Usage: hvrhiveagent.py mode loc chn agrs")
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

def create_external_table(tbl_name: str, client: Client, burst: bool = False) -> str:
    if burst:
        ext_tbl_name = tbl_name + "__bx"
    else:
        ext_tbl_name = tbl_name + "__x"
    crt_stmt = f"CREATE EXTERNAL TABLE {ext_tbl_name} (\n"
    ext_column_dict = generate_column_dict(tbl_name, 'external', client)
    for key, val in ext_column_dict.items():
        crt_stmt += f"`{key}` {val}, \n"
    crt_stmt = crt_stmt.rstrip(", \n") + ")\nROW FORMAT SERDE \n 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'\nWITH SERDEPROPERTIES ("
    serde_props, tbl_props = get_csv_format(client)
    crt_stmt += f"\n  {serde_props})\nSTORED AS TEXTFILE LOCATION '{options.staging_db}/{tbl_name}/'\nTBLPROPERTIES (\n    {tbl_props})"
    return ext_column_dict, ext_tbl_name, crt_stmt

def create_internal_table(tbl_name: str, client: Client, burst: bool = False) -> str:
    if burst:
        int_tbl_name = tbl_name + "__b"
    else:
        int_tbl_name = tbl_name
    crt_stmt = f"CREATE TABLE {int_tbl_name} (\n"
    int_column_dict = generate_column_dict(tbl_name, 'internal', client)
    for key, val in int_column_dict.items():
        crt_stmt += f"`{key}` {val}, \n"
    if options.distribution_keys != '':
        dist_keys = ''
        dist_key_list = options.distribution_keys.split(';')
        for tbl_keys in dist_key_list:
            tbl, keys = tbl_keys.split(':')
            if tbl == tbl_name:
                dist_keys = keys.split(',')
        if dist_keys != []:
            crt_stmt = crt_stmt.rstrip(", \n") + f")\nCLUSTERED BY ("
            for key in dist_keys:
                crt_stmt += f"`{key}`, "
            crt_stmt = crt_stmt.rstrip(", ") + ")\n"
        else:
            LOGGER.warning(f"No distribution keys found for table {tbl_name}, clustering by first column")
            first_key = list(int_column_dict.keys())[0]
            crt_stmt = crt_stmt.rstrip(", \n") + f")\nCLUSTERED BY (`{first_key}`)\n"
    #TODO: make number of buckets configurable
    crt_stmt += f"INTO 4 BUCKETS "
    crt_stmt = crt_stmt + f"STORED AS ORC TBLPROPERTIES ('transactional'='true')"
    return int_column_dict, int_tbl_name, crt_stmt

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
        column_dict['hvr_change_time'] = "timestamp"
        column_dict['hvr_change_op'] = "int"
        column_dict['hvr_change_sequence'] = "varchar(45)"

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
            #return
        else:
            tbls = os.getenv('HVR_TBL_NAMES', '').split(':')
            LOGGER.info(f"Tables to process: {tbls}")
            LOGGER.debug(f"Column names: {os.getenv('HVR_COL_NAMES', '')}")
            cols = os.getenv('HVR_COL_NAMES', '').split(':')
            if os.getenv('HVR_FILE_LOC', '') != '':
                options.staging_hvr = os.getenv('HVR_FILE_LOC', '')
                LOGGER.debug(f"Staging HVR location set to: {options.staging_hvr}")
            LOGGER.debug(f"File names: {os.getenv('HVR_FILE_NAMES', '')}")
            files = os.getenv('HVR_FILE_NAMES', '').split(':')
            for tbl in tbls:
                LOGGER.info(f"Processing table: {tbl}")
                column_dict_ext, ext_tbl_nm, create_stmt_ext = create_external_table(tbl, client)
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
                _, int_tbl_nm, create_stmt_int = create_internal_table(tbl, client)
                LOGGER.info(f"Dropping internal table {int_tbl_nm} if exists")
                cur.execute(f'''DROP TABLE IF EXISTS `{options.database}`.`{int_tbl_nm}`''')
                LOGGER.debug(f"Dropped table {int_tbl_nm}")
                LOGGER.info(f"Creating internal table for {tbl}")
                LOGGER.debug(f"Create statement:\n{create_stmt_int}")
                cur.execute(create_stmt_int)
                LOGGER.info(f"Created internal table {int_tbl_nm}")

    if options.mode == 'integ_end':
        LOGGER.info("Integ cycle end")
        # Tables to process this cycle
        if os.getenv('HVR_TBL_NAMES', '') == '':
            LOGGER.debug("No tables to process this cycle")
            #return
        else:
            tbls = os.getenv('HVR_TBL_NAMES', '').split(':')
            LOGGER.debug(f"Tables to process this cycle: {tbls}")
        LOGGER.info("Creating burst tables")
        # Columns for each table:
        cols = os.getenv('HVR_COL_NAMES', '').split(':')
        if cols != ['']:
            if len(tbls) != len(cols):
                LOGGER.error("Number of tables and columns do not match")
                #return
            tbl_dict = {}
            for i, tbl in enumerate(tbls):
                tbl_dict[tbl] = cols[i].split(',')
        LOGGER.info(f"Column names: {os.getenv('HVR_COL_NAMES', '')}")
        LOGGER.info(f"File locations: {os.getenv('HVR_FILE_LOC', '')}")
        LOGGER.info(f"File names: {os.getenv('HVR_FILE_NAMES', '')}")
    
    cur.close()
    conn.close()
    
    #hdfs = hdfs_connect(host=options.hdfs_host, port=options.hdfs_port, user='ubuntu')
    # List directory contents
    # for info in hdfs.get_file_info(fs.FileSelector('/data/hvr')):
    #     print(info.path)

    #with hdfs.open_input_file('/data/hvr/20251014135813080-outpatient_provider.csv') as f:
    #    head = f.read(1024).decode('utf-8')
    #    print(repr(head))
    # sample = head
    # dialect = csv.Sniffer().sniff(sample)
    # print(dialect.delimiter)
    # print(f"{dialect.lineterminator}")
    # print(dialect.escapechar)
    # match = re.search(r'(\r\n|\r|\n)', head)
    # lineterm = match.group(1) if match else None
    # print(f"Line terminator: {repr(lineterm)}")

    # Read file
    # with hdfs.open_input_file('/data/hvr/20251012150526254-physician_visits.csv') as f:
    #    data = f.read()
    #    print(data)
    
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
    options.hub = 'hvrhub'
    options.channel = 'ora19_hdfs'

    main()
    
    '''
    # req = requests.post(
    #     client.uri + "/auth/v1/password",
    #     data=json.dumps(
    #         {
    #             "username": client.username,
    #             "password": client.password,
    #             "refresh": "token",
    #         }
    #     ),
    #     headers=client.header_nonauth(),
    #     verify=client.verify_ssl
    # )
    # print(req.status_code)
    # print(req.text)
    # print(req.headers)
    # print(req.json())
    
    # resp = client.get('/api/v6.2.5.9/hubs/hvrhub/definition/channels/psq_hdfs/tables',{'fetch':'cols'}, {}, None, True)
    # print(resp)
    #"/api/latest/hubs/{hub}/definition/channels/{channel}/tables/{table}".format(
    #     hub=options.hub, channel=options.channel, table=tablename), {'fetch':'cols'}, {}, None, True
    #print(options.mode, options.location, options.channel, options.hvr_opts, options.trace)
    '''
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