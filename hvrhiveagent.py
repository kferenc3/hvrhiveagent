#!python3

################################################################################
# 
# NAME
#     hvrhiveagent.py - HVR Hive agent plugin script
#
# SYNOPSIS
#     as agent
#     python hvrhiveagent.py mode chn loc args
#   
# DESCRIPTION
#     This script can be used to refresh and integrate data into HIVE ACID tables from HDFS.
#     HVR calls it as an AgentPlugin at the end of every integrate cycle (integ_end) and refresh (refr_write_end).
#     Other modes, or cycles without tables, are ignored.
#     The channel must be a TimeKey channel writing CSV files to HDFS, with the channel name in the file path:
#       RenameExpression={hvr_chn_name}/{hvr_tbl_name}/{hvr_integ_tstamp}.csv
#     See README.md ("Channel setup requirements") for details.
#     Example action:
#       AgentPlugin /Command=/home/fivetran/hvr_config/plugin/agent/hvrhiveagent.py /UserArgument="-r -d hvr_is_deleted -t hvr_integ_tstamp -p"
#     Generate keys with:
#     openssl genpkey -algorithm RSA -out private.pem -pkeyopt rsa_keygen_bits:2048
#     openssl rsa -in private.pem -RSAPublicKey_out -out public.pem
#     The private key must not be passphrase-protected.
#
# OPTIONS
#     -r - drop and re-create the Hive tables during refresh. Without -r a refresh creates missing tables, re-creates tables whose
#          definition differs from HVR and truncates the target table before loading
#     -p - use 'partition_date' as the default partitioning column. If this is set an additional column is added to the target with values derived from
#          hvr_integ_tstamp (delivered in the hvr_change_time column of a TimeKey channel)
#          This can be overridden for some (or all) tables using the HVR_HIVEAGENT_PARTKEYS variable
#     -d [column name] - turn on soft-delete mode. The name of the soft-delete column is an optional argument. The default is `hvr_is_deleted`
#          The column is a smallint: deleted rows are flagged 1, live rows are 0
#     -t [column name] - add a timestamp column to the target table holding the integrate timestamp (hvr_integ_tstamp, taken from hvr_change_time).
#          The name of the column is an optional argument. The default value is `hvr_change_time`
#     WARNING! -d and -t should be added as separate flags. Combined short flags (e.g.: -rdt) could lead to unexpected results.
#      
#
# ENVIRONMENT VARIABLES
#     The following environment variables are required for correct operation of
#     the agent, or influence the behavior of the agent:
#       
#     HVR_HIVEAGENT_TRACE (optional)
#         Enables tracing of the AgentPlugin
#           0 - Tracing is off. Only ERRORS and WARNINGS are displayed (default)
#           1 - Info level messages are also logged
#           2 - Detailed debug level tracing
#
#     HVR_HIVEAGENT_HVRCONNECT (mandatory)
#        Encrypted hub connection string. It decrypts to: <uri> <username> pwd|refr <secret>
#        pwd|refr is a literal switch that tells the agent which authentication to use, it is not the secret itself:
#          pwd  - password authentication, <secret> is the password
#          refr - refresh token authentication, <secret> is the refresh token
#        E.g. with password authentication: http://localhost:4341 hubuser pwd password
#        Create the value with hvr_pwd_encrypt.py. Its message argument is "<uri> <username> pwd" or "<uri> <username> refr" (the literal
#        switch, not the secret). The script prompts for the secret and appends it before encrypting. The secret must not contain spaces.
#        The resulting encrypted string should be the value of this variable
#
#     HVR_HIVEAGENT_VERIFYSSL (optional)
#        Unset (default)   - the HVR truststore /hvr/hvr6/hvr_config/etc/cert/cm-auto-global_truststore.pem is used for both the hub and Hive
#        1                 - the hub is verified against the system CA store. Hive still uses the default truststore
#        0                 - hub certificate verification is disabled. Hive still requires the default truststore file to exist and is still
#                            verified when a password is configured
#        Path to CA bundle - Any other value is used as the CA bundle for both the hub and Hive. This allows for SSL verification even with self-signed certificates.
#        
#     HVR_HIVEAGENT_STAGINGDB (mandatory)
#        Full hdfs://hostname:port/path URI of the channel's HDFS staging directory. The path must end with the channel name,
#        e.g. hdfs://localhost:9000/data/hvr6/warehouse/hive_plugin/ora19_hdfs
#        The external tables are created on <this path>/<table>/. At the start of every cycle any .csv file under this path that is not in the
#        current cycle's file list is moved to _hvr_archive/, so do not use the directory for anything else.
#            
#     HVR_HIVEAGENT_DISTKEYS
#         Key-pair values of distribution keys for each table. Tables are separated by ';', keys by ','
#         E.g.: tbl1:key1,key2;tbl2:key1,key2,key3
#         Without an entry the distribution key columns defined in HVR are used, then the primary key, then the first column
#
#     HVR_HIVEAGENT_PARTKEYS
#         Key-pair values of partition keys for each table. Tables are separated by ';', keys by ','
#         E.g.: tbl1:key1,key2;tbl2:key1,key2,key3
#         Tables listed here are partitioned by these columns and do not get the default 'partition_date' column (-p)
#
#     HVR_HIVEAGENT_HIVECONNECT
#        Base64 text returned by `hvr_pwd_encrypt.py`. 
#        Decrypts to `host port database username [password]` where password is optional. 
#        Host should be `zookeeper` if the service discovery is zookeeper
#        With a password the agent connects with LDAP over SSL. Without a password it connects without authentication and without SSL. Kerberos is not supported
#     
#     HVR_HIVEAGENT_DATABASE
#        Hive database to use for the target tables. This variable is optional. Its main purpose is to override the target database specified in the hive connect string, 
#        which is useful when the same hive connect string is used for multiple agents with different target databases. 
#        If not provided, the database specified in the hive connect string will be used.
#
#     HVR_HIVEAGENT_ZOOKEEPER
#        Comma separated list of zookeeper hosts used when `zookeeper` is provided as hive host in the hive connect string.
#        E.g.: host1:port,host2:2181,host3:2181
#
#     HDFS_HOST (mandatory)
#       Hostname or IP address of the HDFS location. HDFS is accessed as the Hive username from the hive connect string
# 
#     HDFS_PORT (optional)
#       HDFS port number. Defaults to 9000
# 
#     HVR_ENCRYPT_PRIVKEY (mandatory)
#       Private key path
# 
#     HVR_ENCRYPT_PUBKEY (mandatory)
#       Public key path
#
#     HVR_HUB, HVR_FILE_LOC, HVR_FILE_NAMES, HVR_TBL_NAMES, HVR_BASE_NAMES, HVR_TBL_KEYS, HVR_COL_NAMES
#       Standard HVR environment variables provided automatically during runtime.
# 
# CHANGE_LOG
#     18/03/2026 FK: Initial release
#
################################################################################

import os
import sys
import base64
import requests
import pyarrow.fs as fs
from hiveconn import hive_connect
import logging
import time
import json
import posixpath
import shlex
import argparse
import random
import math
from urllib import parse
from dotenv import load_dotenv
from typing import Dict, List, Tuple, Union
from kazoo.client import KazooClient
from dataclasses import dataclass, field
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import padding

VERSION = "0.1"
CA_TRUSTSTORE_PATH = '/hvr/hvr6/hvr_config/etc/cert/cm-auto-global_truststore.pem'
TARGET_BUCKET_MB = 256

load_dotenv()
#############################
# Logging configuration
LOGGER = logging.getLogger("hvrhiveagent")
formatter = logging.Formatter("%(name)s - %(levelname)s - %(lineno)d - %(message)s ")
LOG_LEVELS = {
        0: logging.WARNING, # Default. Warnings and Errors only
        1: logging.INFO,
        2: logging.DEBUG,
    }
console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)
LOGGER.addHandler(console_handler)
LOGGER.setLevel(logging.INFO)
#############################


class RefreshOptions:
    '''Not used yet'''
    num_slices = None
    slice_num = None
    slices_done = 0
    job_name = None
    source_loc = None
    lock_file = None
    lock_fd = -1
    done_file = None

class Connections:
    hvr6 = None
    hive = None
    hdfs = None

class Options:
    hvr_home = ''
    hvr_config = ''
    hvr_tmp = '/tmp'
    hvr_connect_string = ''
    hub = ''
    hvr_opts = []
    mode = ''
    channel = ''
    location = ''
    trace = 0
    hive_connect_string = ''
    hdfs_host = ''
    hdfs_port = 9000
    staging_hvr = ''
    staging_db = ''
    distribution_keys = ''
    partition_keys = ''
    default_partition = True
    files = ''
    tables = []
    table_base_names = []
    columns = []
    table_keys = {}
    recreate_tables_on_refresh = False
    connections = Connections()
    verify_ssl = CA_TRUSTSTORE_PATH
    isdeleted = ''
    integ_tstamp = ''
    hive_db = ''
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

@dataclass
class Tablespec:
    tbl: str
    tbl_name: str
    internal: bool
    burst: bool
    col_dict: Dict[str, str] = field(default_factory=dict)
    create_stmt: str = ''

class BaseClient:
    def __init__(self, connection_string: Tuple[str, None] = None):
        self.connection_string = connection_string
        if connection_string:
            self.parse_connect_string()
    
    def parse_connect_string(self):
        raise NotImplementedError
    
    def pwd_en_de_crypt(self, msg, mode):
        privloc = os.environ.get('HVR_ENCRYPT_PRIVKEY')
        publoc = os.environ.get('HVR_ENCRYPT_PUBKEY')
        if mode == 'encrypt':
            try:
                with open(publoc, mode='rb') as pubfile:
                    pubdat = pubfile.read()
                public_key = serialization.load_pem_public_key(pubdat)
                pwd = base64.b64encode(public_key.encrypt(
                    msg.encode('utf8'),
                    padding.PKCS1v15(),
                )).decode('ascii')
            except TypeError:
                LOGGER.error(f"Unable to open public key at {publoc}.")
        elif mode == 'decrypt':
            try:
                with open(privloc, mode='rb') as privfile:
                    privdat = privfile.read()
                    private_key = serialization.load_pem_private_key(
                        privdat,
                        password=None,
                    )
                    pwd = private_key.decrypt(
                        base64.b64decode(msg),
                        padding.PKCS1v15(),
                    ).decode('utf-8')
            except TypeError:
                LOGGER.error(f"Unable to open private key at {privloc}.")
        return pwd

class HvrClient(BaseClient):
    
    def __init__(self, connection_string: str = None, verify_ssl: Union[bool, str] = CA_TRUSTSTORE_PATH):
        self.connection_string = connection_string
        self.verify_ssl = verify_ssl
        parsed = self.parse_connect_string()
        self.username = parsed['username']
        self.uri = parsed['uri']
        self.password = parsed.get('password','')        
        self.refresh_token = parsed.get('refresh_token','')
        self.refresh_token_valid_until = parsed.get('refresh_token_valid_until', 0)
        self.bearer_token = None
        self.bearer_token_valid_until = 0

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
                #If the bearer token expired check if there is a refresh token stored
                if self.refresh_token and self.refresh_token_valid_until > time.time():
                    #If the refresh token is still valid use that for authentication
                    LOGGER.debug(f"Using refresh token for HVR authentication")
                    rq = requests.post(
                    self.uri + "/auth/v1/refresh",
                    data=json.dumps(
                        {
                            "refresh_token": self.pwd_en_de_crypt(bytes(self.refresh_token, 'utf-8'), 'decrypt'),
                            "refresh": "token"
                        }
                    ),
                    headers=self.header_nonauth(),
                    verify=self.verify_ssl
                    )
                #If the refresh token is also expired or doesn't exist, fall back to password auth
                else:
                    LOGGER.debug(f"Using password for HVR authentication")
                    rq = requests.post(
                        self.uri + "/auth/v1/password",
                        data=json.dumps(
                            {
                                "username": self.username,
                                "password": self.pwd_en_de_crypt(self.password, 'decrypt'),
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
                    # Store the new refresh token encrypted
                    self.refresh_token = self.pwd_en_de_crypt(rq.json()["refresh_token"],'encrypt')
                    # Force renew 1 day before expiry
                    self.refresh_token_valid_until = time.time() + 604800 - (24 * 60 * 60)
                    return self.bearer_token
                elif rq.status_code == 403:
                    raise Exception("Refresh token invalid or expired")
                else:
                    raise Exception(f"Login failed with status code {rq.status_code}: {rq.text}")

            except Exception as e:
                raise ConnectionError("Cannot login: " + str(e)) from e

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
            LOGGER.debug(f"GET {path} succeeded with status code {rq.status_code}")
            if rq.text and is_json:
                return rq.json()
            elif rq.text:
                return rq.text
            else:
                return None
        else:
            raise ConnectionError(f"GET {path} failed with status code {rq.status_code}: {rq.text}")
    
    def parse_connect_string(self) -> dict:
        hvr_connect = self.pwd_en_de_crypt(self.connection_string, 'decrypt')
        if hvr_connect == '':
            raise ValueError("Invalid connection string")
        args = hvr_connect.strip().split(' ')
        for a in range(0, len(args)):
            if args[a].startswith("'"):
                astr = args[a]
                args[a] = astr[1:-1]
        if len(args) != 4:
            raise ValueError("Expecting HVR connection in the form '<uri> <username> refr/pwd <secret>'")
        uri, username, secret_type, secret = args
        result = {"uri": uri, "username": username}
        if secret_type == "pwd":
            result["password"] = self.pwd_en_de_crypt(secret, "encrypt")
        elif secret_type == "refr":
            result["refresh_token"] = self.pwd_en_de_crypt(secret, "encrypt")
            result["refresh_token_valid_until"] = time.time() + 604800 - (24 * 60 * 60)
        else:
            raise ValueError(f"Secret type must be 'pwd' or 'refr'. Found {args[2]}")
        return result

class HiveClient(BaseClient):
    # hive.Connection(host=host, port=port, username=user, database=database)
    def __init__(self, connection_string: Tuple[str,None] = None, options: Options = None):
        self.connection_string = connection_string
        self.options = options
        parsed = self.parse_connect_string()
        self.username = parsed['username']
        self.host = parsed['host']
        self.port = parsed['port']
        self.database = options.hive_db if options.hive_db else parsed['database']
        self.password = parsed.get('password','')
        self.connection = self.init_connection()
        self.cursor = self.connection.cursor()
        try:
            self.cursor.execute("SET hive.query.timeout.seconds=43200")
        except Exception as e:
            LOGGER.warning(
                "Could not set hive.query.timeout.seconds (%s: %s). Continuing without a "
                "client-side query timeout; a stuck query will block this agent until "
                "HiveServer2 or HVR kills it. Configure the timeout server-side.",
                type(e).__name__, e)

    def init_connection(self):
        cert_path = self.options.verify_ssl if isinstance(self.options.verify_ssl, str) else CA_TRUSTSTORE_PATH
        if not os.path.exists(cert_path):
            raise FileNotFoundError(f"SSL cert not found: {cert_path}")
        if self.password:
            try:
                return hive_connect(
                    host=self.host,
                    port=self.port,
                    username=self.username,
                    database=self.database,
                    password=self.pwd_en_de_crypt(self.password, 'decrypt'),
                    auth='LDAP',
                    check_hostname=True,
                    ssl_cert=cert_path,
                )
            except Exception as e:
                LOGGER.error(f"Hive connection failed. host={self.host}, port={self.port}, "
                         f"user={self.username}, cert_exists={os.path.exists(cert_path)}")
                LOGGER.error(f"Exception type: {type(e).__name__}, cause: {e.__cause__}")
                raise
        else:
            try:
                return hive_connect(host=self.host, port=self.port, username=self.username, database=self.database)
            except Exception as e:
                LOGGER.error(f"Hive connection failed with exception: {e}")
                raise
                
    def close_connection(self):
        self.cursor.close()
        self.connection.close()

    def parse_connect_string(self) -> dict:
        hive_connect = self.pwd_en_de_crypt(self.connection_string, 'decrypt')
        if hive_connect == '':
            raise ValueError("Invalid connection string")
        args = hive_connect.strip().split(' ')
        for a in range(0, len(args)):
            if args[a].startswith("'"):
                astr = args[a]
                args[a] = astr[1:-1]
        
        if len(args) not in (4,5):
            LOGGER.error("Expecting Hive connection in the form 'host port database username [password]'")
            raise ValueError("Expecting Hive connection in the form 'host port database username [password]'")
        host, port, database, username = args[:4]
        result = {"port": int(port), "database": database, "username": username}            
        if host == "zookeeper":
            zookeper_hosts = os.environ.get('HVR_HIVEAGENT_ZOOKEEPER', '')
            if zookeper_hosts == '':
                raise ValueError("Zookeeper has been added as host, but HVR_HIVEAGENT_ZOOKEEPER environment variable is not set")
            zk = None
            try:
                zk = KazooClient(hosts=zookeper_hosts, read_only=True)
                zk.start()
                # servers = [hiveserver2.split(';')[0].split('=')[1].split(':') 
                        # for hiveserver2 
                        # in zk.get_children(path='hiveserver2')]
                uris = []
                for c in zk.get_children(path='hiveserver2'):
                    uris.extend(v for k,v in [x.split('=') for x in zk.get(path=f'hiveserver2/{c}')[0].decode('utf-8').split(';')] if k == 'hive.server2.instance.uri')
                LOGGER.info(f"Discovered HiveServer2 URIs from Zookeeper: {uris}")
                servers = []
                for uri in uris:
                    parsed = parse.urlparse(uri)
                    if not parsed.hostname:
                        parsed = uri.split(':')
                        servers.append([parsed[0], int(parsed[1])])
                    else:
                        servers.append([parsed.hostname, parsed.port])
                LOGGER.info(f"HiveServer2 servers from Zookeeper: {servers}")
                result["host"], result["port"] = random.choice(servers)
            except Exception as e:
                LOGGER.error(f"Unexpected exception during extraction of server details from Zookeeper: {e}")
                raise e
            finally:
                if zk is not None:
                    zk.stop()
        else:
            result["host"] = host
        try:
            result["password"] = self.pwd_en_de_crypt(args[4],'encrypt')
        except IndexError:
            LOGGER.debug("No password provided. Continuing with passwordless connection")
        return result

class HdfsClient():
    def __init__(self, hdfs_host, hdfs_port, user):
        self.hdfs_host = hdfs_host
        self.hdfs_port = hdfs_port
        self.user = user
        self.connection = self.connect_to_hdfs()
        
    def connect_to_hdfs(self):
        return fs.HadoopFileSystem(host=self.hdfs_host, port=self.hdfs_port, user=self.user)

def process_args(argv) -> Options:
    options = Options()
    if len(argv) < 4:
        LOGGER.error("Usage: hvrhiveagent.py mode chn loc [args]")
        raise ValueError("Not enough arguments provided")

    # Parsing command-line arguments
    options.mode     = argv[1]
    options.channel  = argv[2]
    options.location = argv[3]
    cmdargs = []
    for arg in argv[4:]:
        cmdargs.extend(shlex.split(arg))
    parser = argparse.ArgumentParser()
    parser.add_argument('-r', action='store_true')
    parser.add_argument('-p', action='store_true')
    parser.add_argument('-d', nargs='?', const=True, default=None)
    parser.add_argument('-t', nargs='?', const=True, default=None)
    args = parser.parse_args(cmdargs)
    
    options.recreate_tables_on_refresh = args.r
    options.default_partition = args.p

    if isinstance(args.d, str):
        options.isdeleted = args.d
    elif args.d:
        options.isdeleted = 'hvr_is_deleted'
    
    if isinstance(args.t, str):
        options.integ_tstamp = args.t
    elif args.t:
        options.integ_tstamp = 'hvr_change_time'
    
    # Setting log level
    options.trace = int(os.getenv('HVR_HIVEAGENT_TRACE', '0'))
    if options.trace < 0 or options.trace > 2:
        options.trace = 0
        LOGGER.warning("Invalid HVR_HIVEAGENT_TRACE value, using 0 (no tracing)")
    LOGGER.setLevel(LOG_LEVELS.get(options.trace, "WARNING"))
    
    # Read (HVR) environment variables and set runtime options
    options.hvr_home   = os.getenv('HVR_HOME', '')
    options.hvr_config = os.getenv('HVR_CONFIG', '')
    options.hvr_tmp    = os.getenv('HVR_TMP', '/tmp')
    options.hub        = os.getenv('HVR_HUB', 'hvrhub')
    options.files      = os.getenv('HVR_FILE_NAMES', '').split(':')
    options.tables     = os.getenv('HVR_TBL_NAMES', '').split(':')
    options.table_base_names = os.getenv('HVR_BASE_NAMES', '').split(':')
    if len(options.tables) != len(os.getenv('HVR_TBL_KEYS', '').split(':')):
        LOGGER.warning("The number of tables and table keys provided do not match.")
    options.table_keys = {tbl: keys.split(',') for tbl, keys in zip(options.tables, os.getenv('HVR_TBL_KEYS', '').split(':'))}
    LOGGER.debug(f'HVR_TBL_NAMES: {os.getenv("HVR_TBL_NAMES", "")}')
    LOGGER.debug(f'HVR_BASE_NAMES: {os.getenv("HVR_BASE_NAMES", "")}')
    LOGGER.debug(f'HVR_TBL_KEYS: {os.getenv("HVR_TBL_KEYS", "")}')
    LOGGER.debug(f'Parsed table keys: {options.table_keys}')
    options.columns    = os.getenv('HVR_COL_NAMES', '').split(':')
    options.hdfs_host  = os.getenv('HDFS_HOST', '')
    options.hdfs_port  = int(os.getenv('HDFS_PORT', '9000'))
    options.staging_hvr = os.getenv('HVR_FILE_LOC', '')
    LOGGER.debug(f"HVR_FILE_LOC: {options.staging_hvr}")
    options.staging_db  = os.getenv('HVR_HIVEAGENT_STAGINGDB', '')
    LOGGER.debug(f"HVR_HIVEAGENT_STAGINGDB: {options.staging_db}")
    options.distribution_keys = os.getenv('HVR_HIVEAGENT_DISTKEYS', '')
    LOGGER.debug(f"HVR_HIVEAGENT_DISTKEYS: {options.distribution_keys}")
    options.partition_keys = os.getenv('HVR_HIVEAGENT_PARTKEYS', '')
    options.hive_db = os.getenv('HVR_HIVEAGENT_DATABASE', '')
    options.hvr_connect_string = os.getenv('HVR_HIVEAGENT_HVRCONNECT', '')
    options.hive_connect_string = os.getenv('HVR_HIVEAGENT_HIVECONNECT', '')
    try:
        if int(os.getenv('HVR_HIVEAGENT_VERIFYSSL', '')) == 0:
            LOGGER.warning("HVR_HIVEAGENT_VERIFYSSL is 0, SSL verification is disabled")
            options.verify_ssl = False
        elif int(os.getenv('HVR_HIVEAGENT_VERIFYSSL', '')) == 1:
            options.verify_ssl = True
        else:
            raise ValueError
    except ValueError:
        if os.getenv('HVR_HIVEAGENT_VERIFYSSL', '') != '':
            options.verify_ssl = os.getenv('HVR_HIVEAGENT_VERIFYSSL')
            LOGGER.debug(f"Cert path read from variable: {options.verify_ssl}")
        else:
            options.verify_ssl = CA_TRUSTSTORE_PATH
            # options.verify_ssl = False # DEBUG ONLY

    if not options.tables or options.tables == ['']:
        # To avoid unnecessary connections when there are no tables to process in the cycle
        LOGGER.debug("No tables to process this cycle")
        return None
    
    LOGGER.info(f"hvrhiveagent v{VERSION} starting")
    
    if options.hvr_connect_string:
        options.connections.hvr6 = HvrClient(connection_string=options.hvr_connect_string, verify_ssl=options.verify_ssl)
        LOGGER.debug(f"HVR client successfully created")
    else:
        raise Exception("No HVR connection string was supplied.")
    if options.hive_connect_string:
        options.connections.hive = HiveClient(options.hive_connect_string, options)
        LOGGER.debug(f"Successfully connected to Hive")
    else:
        raise Exception("No Hive connection string was supplied.")
    
    if not options.verify_ssl:
        requests.packages.urllib3.disable_warnings()
    try:
        options.connections.hdfs = HdfsClient(options.hdfs_host, options.hdfs_port, options.connections.hive.username)
        LOGGER.debug(f"Successfully connected to HDFS")
    except Exception as e:
        LOGGER.error(f"Failed to create HDFS client: {e}")
        raise

    return options

def _ideal_bucket_count(tbl: str) -> int:
    """Calculate ideal bucket count from HDFS staging file sizes.
    
    Only called during refresh (refr_write_end), where staging files
    represent the full dataset — so no estimation fallback is needed.
    Bucket count is rounded up to the nearest power of 2 and clamped to [1, 256].
    """
    CSV_TO_ORC_RATIO = 7  # ORC is ~5-10x smaller than CSV; 7 is a conservative midpoint
    target_bytes = TARGET_BUCKET_MB * 1024 * 1024

    parsed = parse.urlparse(options.staging_db)
    table_dir = f"{parsed.path.rstrip('/')}/{tbl}"
    try:
        infos = options.connections.hdfs.connection.get_file_info(
            fs.FileSelector(table_dir, recursive=True)
        )
        csv_bytes = sum(info.size for info in infos if info.type == fs.FileType.File)
        for info in infos:
            LOGGER.debug(f"Found HDFS file: {info.path} ({info.size} bytes)")
    except Exception as e:
        LOGGER.warning(f"Could not read HDFS staging size for {tbl}: {e}; defaulting to 1 bucket")
        return 1

    if not csv_bytes:
        LOGGER.warning(f"No staging files found for {tbl}; defaulting to 1 bucket")
        return 1

    orc_bytes = csv_bytes // CSV_TO_ORC_RATIO
    raw = max(1,math.ceil(orc_bytes / target_bytes))
    count = min(max(1, 1 << (raw - 1).bit_length()), 256)

    LOGGER.info(
        f"Bucket count for `{tbl}`: {count} "
        f"(CSV {csv_bytes / 1024**2:.1f} MB → est. ORC {orc_bytes / 1024**2:.1f} MB, "
        f"target {TARGET_BUCKET_MB} MB/bucket)"
    )
    return count

def has_default_partition(tbl: str) -> bool:
    """Returns True if this table uses the default partition_date column."""
    if options.partition_keys:
        for pk in options.partition_keys.split(';'):
            if pk.startswith(f"{tbl}:"):
                return False  # table has a manual override
    return bool(options.default_partition)

def _manual_partition_keys(tbl: str) -> List[str]:
    """Returns the partition key columns set for this table in HVR_HIVEAGENT_PARTKEYS (empty if none)."""
    keys = []
    for pk in options.partition_keys.split(';'):
        if pk.startswith(f"{tbl}:"):
            keys.extend(pk.split(':')[1].split(','))
    return keys

def generate_table_name(tbl: str, burst: bool = False, internal: bool = False) -> str:
    if not internal and not burst:
        suffix = "__x"
    elif internal and not burst:
        suffix = ""
    elif not internal and burst:
        suffix = "__bx"
    elif internal and burst:
        suffix = "__b"
    if options.table_base_names[options.tables.index(tbl)] != tbl:
        LOGGER.debug(f"Base name for table {tbl} is {options.table_base_names[options.tables.index(tbl)]}")
        return f"{options.table_base_names[options.tables.index(tbl)]}{suffix}"
    else:
        return f"{tbl}{suffix}"

def create_table(tbl: str, burst: bool = False, internal: bool = False) -> Tablespec:
    # TODO: __x and __bx are essentially the same. Currently the burst logic is not separated on the external layer
    
    tbl_spec = Tablespec(
        tbl = tbl,
        burst = burst,
        internal = internal,
        tbl_name = generate_table_name(tbl=tbl, burst=burst, internal=internal)
    )

    tbl_spec.col_dict, primary_keys = generate_column_dict(tbl_name=tbl_spec.tbl, internal=tbl_spec.internal, burst=tbl_spec.burst)
    
    crt_start = "EXTERNAL " if not internal else ""
    crt_stmt = f"CREATE {crt_start}TABLE `{tbl_spec.tbl_name}` (\n"
    crt_end = ""
    if not internal:
        col_dict = tbl_spec.col_dict.copy()
        crt_end = ")\nROW FORMAT SERDE \n 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'\nWITH SERDEPROPERTIES ("
        serde_props, tbl_props = get_csv_format()
        crt_end += f"\n  {serde_props})\nSTORED AS TEXTFILE LOCATION '{options.staging_db.rstrip('/')}/{tbl_spec.tbl}/'\nTBLPROPERTIES (\n    {tbl_props})"
    else:
        col_dict = tbl_spec.col_dict.copy()
        if options.partition_keys != '':
            part_keys = options.partition_keys.split(';')
            part_key_str = ""
            for pk in part_keys:
                if pk.startswith(f"{tbl_spec.tbl}:"):
                    pk_list = pk.split(':')[1].split(',')
                    for k in pk_list:
                        try:
                            part_key_str += f"`{k}` {col_dict.pop(k)}, "
                            if k in primary_keys:
                                primary_keys.remove(k)
                        except KeyError:
                            LOGGER.warning(f"Partition key {k} for table {tbl_spec.tbl} not found in column definitions, skipping this partition key")
            if part_key_str != "":
                crt_end += f")\nPARTITIONED BY ({part_key_str.rstrip(', ')})\nCLUSTERED BY ("
            else:
                if options.default_partition:
                    LOGGER.debug(f"No manual partition key override for table {tbl_spec.tbl}, partitioning by default 'partition_date' column.")
                    crt_end += f")\nPARTITIONED BY (`partition_date` DATE)\nCLUSTERED BY ("
                else:
                    crt_end += f")\nCLUSTERED BY ("
        else:
            if options.default_partition:
                LOGGER.debug(f"No manual partition key override for table {tbl_spec.tbl}, partitioning by default 'partition_date' column.")
                crt_end += f")\nPARTITIONED BY (`partition_date` DATE)\nCLUSTERED BY ("
            else:
                crt_end += f")\nCLUSTERED BY ("
        if options.distribution_keys != '':
            dist_keys = []
            dist_key_list = options.distribution_keys.split(';')
            for tbl_keys in dist_key_list:
                if ':' in tbl_keys:
                    d_tbl, keys = tbl_keys.split(':', 1)
                    if d_tbl.strip() == tbl_spec.tbl:
                        dist_keys = [k.strip() for k in keys.split(',')]
                else:
                    LOGGER.warning(f"Invalid distribution key format for table {tbl_spec.tbl}, skipping distribution keys. Expected format: tbl1:key1,key2;tbl2:key1,key2,key3")
            if dist_keys != []:
                for key in dist_keys:
                    crt_end += f"`{key}`, "
                crt_end = crt_end.rstrip(", ") + ")\n"
            else:
                if primary_keys:
                    LOGGER.debug(f"No distribution keys found for table {tbl_spec.tbl}, clustering by primary keys")
                    crt_end += ", ".join(f"`{k}`" for k in primary_keys) + ")\n"
                else:
                    LOGGER.debug(f"No distribution keys or primary keys found for table {tbl_spec.tbl}, clustering by first column")
                    first_key = list(col_dict.keys())[0]
                    crt_end += f"`{first_key}`)\n"
        else:
            if primary_keys:
                LOGGER.debug(f"No distribution keys found for table {tbl_spec.tbl}, clustering by primary keys")
                crt_end += ", ".join(f"`{k}`" for k in primary_keys) + ")\n"
            else:
                LOGGER.debug(f"No distribution keys or primary keys found for table {tbl_spec.tbl}, clustering by first column")
                first_key = list(col_dict.keys())[0]
                crt_end += f"`{first_key}`)\n"
        buckets = _ideal_bucket_count(tbl_spec.tbl) if not burst else 1
        crt_end += f"INTO {buckets} BUCKETS STORED AS ORC TBLPROPERTIES ('transactional'='true')"
    for key, val in col_dict.items():
        crt_stmt += f"`{key}` {val}, \n"
    if primary_keys:
        crt_stmt += f"CONSTRAINT pk_{tbl_spec.tbl_name} PRIMARY KEY ({', '.join(f'`{k}`' for k in primary_keys)}) DISABLE NOVALIDATE\n"
    crt_stmt = crt_stmt.rstrip(", \n") + crt_end
    tbl_spec.create_stmt = crt_stmt
    # return col_dict, tbl_name, crt_stmt
    return tbl_spec

def insert_data(src_tbl: Tablespec, tgt_tbl: Tablespec):
    #TODO error handling, making sure there are matching columns
    cols_for_insert = ", ".join([f"`{col}`" for col in src_tbl.col_dict.keys() if col in tgt_tbl.col_dict.keys()])
    
    extra_cols = []
    extra_vals = []

    if options.isdeleted and options.isdeleted in tgt_tbl.col_dict:
        extra_cols.append(f"`{options.isdeleted}`")
        extra_vals.append("0")
    
    if options.integ_tstamp and options.integ_tstamp in tgt_tbl.col_dict:
        # Source column is always hvr_change_time in the burst table;
        # options.integ_tstamp is the configurable name on the target side
        extra_cols.append(f"`{options.integ_tstamp}`")
        extra_vals.append(f"`hvr_change_time`")
    
    # Insert is performed either on the main target or the internal burst.
    # The strip is necessary as the column info in the repository is stored on the main table
    if has_default_partition(tgt_tbl.tbl):
        extra_cols.append(f"`partition_date`")
        extra_vals.append(f"CAST(`hvr_change_time` AS DATE)")

    if extra_cols:
        insert_col_list = f"({cols_for_insert}, {', '.join(extra_cols)})"
        insert_select_list = f"{cols_for_insert}, {', '.join(extra_vals)}"
    else:
        insert_col_list = f"({cols_for_insert})"
        insert_select_list = cols_for_insert

    insert_stmt = f"INSERT INTO `{tgt_tbl.tbl_name}` {insert_col_list} SELECT {insert_select_list} FROM `{src_tbl.tbl_name}`"
    LOGGER.debug(f"{insert_stmt}")
    return insert_stmt

def get_csv_format():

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
    resp = options.connections.hvr6.get(
        f"/api/latest/hubs/{options.hub}/definition/channels/{options.channel}/actions", {"action_type": "FileFormat"}, {}, None, True)
    if not resp:
        LOGGER.debug("No file format actions found for channel, using defaults")
        tbl_props = f"'skip.header.line.count' = '1'" # Default to 1 header line, as that is the most common case. This can be overridden by table properties if needed
        serde_props = f"'field.delim'='{default_separator}',\n 'line.delim'='{default_lineterminator}',\n 'escape.delim'='{default_escapechar}',\n 'serialization.null.format'='{default_nullstr}',\n 'hive.lazysimple.extended_boolean_literal'='true'"
        return serde_props, tbl_props
    LOGGER.debug(f"File format successfully retreived from API")
    for action in resp:
        if 'HeaderLine' in action['params'].keys():
            tbl_props = f"'skip.header.line.count' = '{action['params']['HeaderLine']}'"
        else:
            tbl_props = f"'skip.header.line.count' = '1'" # If not set we assume header is on line 1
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

def generate_column_dict(tbl_name: str, internal: bool = False, burst: bool = False) -> dict:
    column_dict = {}
    LOGGER.debug(f"Calling endpoint: /api/latest/hubs/{options.hub}/definition/channels/{options.channel}/tables/{tbl_name}/cols")
    resp = options.connections.hvr6.get(
        "/api/latest/hubs/{hub}/definition/channels/{channel}/tables/{table}/cols".format(
            hub=options.hub, channel=options.channel, table=tbl_name), 
            {}, {}, None, True
    )
    if resp:
        LOGGER.debug(f"Column definitions successfully fetched from HUB repository")
    # Build a name→keys map from the env variable (order-independent).
    # If a table is not listed in the env variable, fall back to keys from the API.
    dist_key_map = {}
    if options.distribution_keys:
        for entry in options.distribution_keys.split(';'):
            if ':' in entry:
                t, keys = entry.split(':', 1)
                dist_key_map[t.strip()] = [k.strip() for k in keys.split(',')]
            else:
                LOGGER.warning(f"Invalid distribution key entry '{entry}', expected format 'table:key1,key2,...'")
    dist_keys = dist_key_map.get(tbl_name, [])
    dist_key_from_variable = bool(dist_keys)

    primary_keys = []
    for col in resp:
        column_dict[col] = convert_datatypes(resp[col]['data_type'], resp[col]['attributes'])
        if internal:
            if not resp[col]['attributes']['nullable'] and 'key' not in resp[col]:
                column_dict[col] += " NOT NULL"
            if not dist_key_from_variable and 'distrib_key' in resp[col]:
                dist_keys.append(col)
            if 'key' in resp[col]:
                primary_keys.append(col)

    if not burst and internal:
        if options.isdeleted:
            column_dict[options.isdeleted] = "smallint"
        if options.integ_tstamp:
            column_dict[options.integ_tstamp] = "timestamp"
    else:
        #TODO metadata column custom naming, additional columns parsed from perository col properties
        column_dict['hvr_change_op'] = "int"
        column_dict['hvr_change_sequence'] = "varchar(45)"
        column_dict['hvr_change_time'] = "timestamp" if internal else "varchar(50)"

    if not dist_key_from_variable and dist_keys:
        separator = ';' if options.distribution_keys else ''
        options.distribution_keys += f"{separator}{tbl_name}:{','.join(dist_keys)}"
    
    return column_dict, primary_keys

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
    elif dtype in ['varchar2', 'varchar']:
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
    elif dtype == 'smalldatetime':
        return "timestamp"
    elif dtype == 'ansidate':
        return "date"
    elif dtype == 'time (mysql)':
        return "varchar(25)"
    elif dtype == 'nvarchar':
        charlen = attrs.get('charlen', 255)
        return f"varchar({charlen})"
    elif dtype in ['nvarchar(max)', 'varchar(max)']:
        return "string"
    elif dtype == 'ntext':
        return "string"
    elif dtype.startswith('int'):
        return "int"
    elif dtype == 'bigint':
        return "bigint"
    elif dtype == 'smallint':
        return "smallint"
    elif dtype == 'tinyint':
        return "smallint"
    elif dtype == 'bit':
        return "boolean"
    elif dtype == 'bit (mysql)':
        bitlen = attrs.get('bitlen', 1)
        return f"varchar({bitlen})"
    elif dtype == 'numeric':
        precision = attrs.get('precision', None)
        scale = attrs.get('scale', None)
        if scale and precision:
            return f"decimal({precision},{scale})"
        elif precision:
            return f"decimal({precision},0)"
        else:
            return "double"
    else:
        LOGGER.warning(f"Unknown data type '{dtype}', defaulting to varchar(255)")
        return "varchar(255)"

def _normalize_parts(path):
    if path.startswith("hdfs://"):
        path = path.split("//", 1)[1].split("/", 1)[-1]
    return [p for p in path.split("/") if p]

def _resolve_staging_path(file_path, staging_root):
    """Resolve a file path from options.files to an absolute HDFS path.

    Depending on the channel setup the staging root and the list of file names can contain 
    overlapping sections (e.g Staging root: hdfs://localhost:9000/data/hvr6/ora19_hdfs; file name: ora19_hdfs/testtable/20260722130400619.csv)
    This function normalizes those overlaps for the two file archive functions.
    """
    if file_path.startswith("hdfs://") or file_path.startswith("/"):
        return file_path

    staging_parts = _normalize_parts(staging_root)
    file_parts = _normalize_parts(file_path)
    
    # Find the longest suffix of staging_parts that matches a prefix of file_parts
    for k in range(len(staging_parts), 0, -1):
        if staging_parts[-k:] == file_parts[:k]:
            rel_parts = file_parts[k:]
            break
    else:
        rel_parts = file_parts

    return staging_root.rstrip('/') + '/' + '/'.join(rel_parts)

def archive_stale_files():
    """
    Move any CSV files in the staging directory that are NOT listed in options.files
    to {options.staging_db}/_hvr_archive. Called once before processing any tables
    to prevent stale files from causing data issues in Hive.
    """
    if not options.staging_db:
        raise ValueError("options.staging_db must be set before archiving stale files")

    parsed_root = parse.urlparse(options.staging_db)
    staging_root = None
    if parsed_root.scheme == 'hdfs' and parsed_root.netloc:
        staging_root = (parsed_root.path or '/').rstrip('/')
    if not staging_root:
        raise ValueError("Invalid staging HVR path: {}".format(options.staging_db))

    archive_root = f"{staging_root}/_hvr_archive"

    # Build a set of all known absolute paths from this cycle's file list
    known_files = set()
    for tbl_files in options.files:
        for raw_path in tbl_files.split(','):
            file_path = raw_path.strip()
            if not file_path:
                continue
            known_files.add(_resolve_staging_path(file_path, staging_root))
    LOGGER.debug(f"List of known files: {', '.join(known_files)}")
    # List all files recursively, skip the archive subtree
    selector = fs.FileSelector(staging_root, recursive=True)
    all_infos = options.connections.hdfs.connection.get_file_info(selector)
    LOGGER.debug(f"File information for stale file check. Listing all csv files in staging directory: {staging_root} (except archive subtree: {archive_root})")
    for info in all_infos:
        if info.path.endswith('.csv') and not info.path.startswith(archive_root + "/"):
            LOGGER.debug(f"Found HDFS file: {info.path} ({info.size} bytes)")
    stale = [
        info for info in all_infos
        if info.type == fs.FileType.File
        and info.path.endswith('.csv')
        and not info.path.startswith(archive_root + "/")
        and info.path not in known_files
    ]

    if not stale:
        LOGGER.debug("No stale CSV files found in staging directory")
        return

    LOGGER.info(f"Found {len(stale)} stale CSV file(s) to archive before processing")
    options.connections.hdfs.connection.create_dir(archive_root, recursive=True)

    for info in stale:
        src_path = info.path
        rel_path = src_path[len(staging_root) + 1:] if src_path.startswith(staging_root + "/") else posixpath.basename(src_path)
        dest_path = f"{archive_root}/{rel_path}"
        dest_parent = posixpath.dirname(dest_path)
        if dest_parent:
            options.connections.hdfs.connection.create_dir(dest_parent, recursive=True)
        LOGGER.info(f"Archiving stale file {src_path} to {dest_path}")
        options.connections.hdfs.connection.move(src_path, dest_path)
    if stale:
        LOGGER.info(f"Archived {len(stale)} stale file(s)")

def archive_files(tbl):
    """
    Move the files listed in options.files into {options.staging_db}/_hvr_archive.
    Creates the archive directory (and any necessary parents) when missing.
    """
    if not options.staging_db:
        raise ValueError("options.staging_db must be set before archiving files")

    if not options.files:
        LOGGER.debug("No files provided in options.files; nothing to archive")
        return

    parsed_root = parse.urlparse(options.staging_db)
    staging_root = None
    if parsed_root.scheme == 'hdfs' and parsed_root.netloc:
        staging_root = (parsed_root.path or '/').rstrip('/')
    if not staging_root:
        raise ValueError("Invalid staging HVR path: {}".format(options.staging_db))
    archive_root = f"{staging_root}/_hvr_archive"
    options.connections.hdfs.connection.create_dir(archive_root, recursive=True)

    for tbl_files in options.files:
        for raw_path in tbl_files.split(','):
            path = raw_path.strip()
            if tbl in _normalize_parts(path):
                file_path = path
            else:
                file_path = None
            if not file_path:
                continue

            src_path = _resolve_staging_path(file_path, staging_root)

            info = options.connections.hdfs.connection.get_file_info(src_path)
            LOGGER.debug(f"File information for archiving {src_path}: {info.type}, {info.path}, {info.size}")
            if info.type != fs.FileType.File:
                LOGGER.warning(f"Skipping {src_path}; expected a file but found {info.type}")
                continue

            if src_path.startswith(staging_root + "/"):
                rel_path = src_path[len(staging_root) + 1 :]
            else:
                rel_path = posixpath.basename(src_path)

            dest_path = f"{archive_root}/{rel_path}"
            dest_parent = posixpath.dirname(dest_path)
            if dest_parent:
                options.connections.hdfs.connection.create_dir(dest_parent, recursive=True)

            LOGGER.debug(f"Archiving {src_path} to {dest_path}")
            options.connections.hdfs.connection.move(src_path, dest_path)
    LOGGER.info(f"Archiving files for {tbl} completed")

def table_exists(database, table_name):
    options.connections.hive.cursor.execute(f"SHOW TABLES in `{database}` LIKE '{table_name}'")
    return options.connections.hive.cursor.fetchone() is not None

def describe_table(database, table_name):
    options.connections.hive.cursor.execute(f"DESCRIBE `{database}`.`{table_name}`")
    cols = {}
    for name, data_type, *_ in options.connections.hive.cursor.fetchall():
        if name and not name.startswith('#'):
            cols[name] = data_type
    return cols

def merge_data(src_tbl: Tablespec, tgt_tbl: Tablespec):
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
    # Determine keys, ON clause and columns for insert
    try:
        keys = options.table_keys[tgt_tbl.tbl]
    except KeyError:
        LOGGER.error(f"Table {tgt_tbl.tbl} not in HVR_TBL_KEYS")
        raise KeyError(f"Table {tgt_tbl.tbl} not in HVR_TBL_KEYS")
    insert_cols = [col for col in src_tbl.col_dict.keys() if col in tgt_tbl.col_dict.keys()]
    on_clause = " AND ".join(f"bas_.`{k}` = bur_.`{k}`" for k in keys if k in tgt_tbl.col_dict.keys() and k in src_tbl.col_dict.keys())
    if not on_clause:
        raise ValueError(
            f"Cannot build MERGE ON clause for `{tgt_tbl.tbl_name}`: "
            f"no valid key columns found in both src and tgt"
        )
    LOGGER.debug(f'merge tgt={tgt_tbl.tbl_name} src={src_tbl.tbl_name} keys={keys} on_clause={on_clause}')
    LOGGER.debug(f'tgt cols: {list(tgt_tbl.col_dict.keys())}')
    LOGGER.debug(f'src cols: {list(src_tbl.col_dict.keys())}')
    key_partition = ", ".join(f"`{k}`" for k in keys if k != 'hvr_change_sequence')
    missing_keys = [k for k in keys if (k not in tgt_tbl.col_dict or k not in src_tbl.col_dict) and not k.startswith('hvr_')]
    if missing_keys:
        LOGGER.warning(f"Missing key columns for merge condition: {missing_keys}. This may lead to incorrect merges if there are multiple records with the same key values.")
    if len([k for k in keys if not k.startswith('hvr_')]) == len([c for c in tgt_tbl.col_dict if not c.startswith('hvr_')]):
        LOGGER.warning(f"All columns are defined as keys for table `{tgt_tbl.tbl_name}`. This may lead to duplicate rows in the target.")
    
    # Stats for logging and to determine if a truncate occurred, which requires special handling
    options.connections.hive.cursor.execute(f"""
        SELECT
            COUNT(CASE WHEN `hvr_change_op` IN (0,10,20,30)          THEN 1 END),
            COUNT(CASE WHEN `hvr_change_op` IN (3,4,13)              THEN 1 END),
            COUNT(CASE WHEN `hvr_change_op` IN (1,21,11,31,41,51)    THEN 1 END),
            COUNT(CASE WHEN `hvr_change_op` IN (2,22,12,32,42,52)    THEN 1 END),
            COUNT(CASE WHEN `hvr_change_op` = 5                      THEN 1 END)
        FROM {options.connections.hive.database}.`{src_tbl.tbl_name}`
        """)
    dels, bef_upd, ins, aft_upd, truncates = options.connections.hive.cursor.fetchone()

    #################################################################################################
    # Temporary                                                                                     #
    # Disable map-join optimization to prevent OOM during MERGE on large burst tables.              #
    # Remove once the cluster is tuned with sufficient memory for broadcast joins.                  #
    # options.connections.hive.cursor.execute("SET hive.auto.convert.join=false")                     #
    # options.connections.hive.cursor.execute("SET hive.auto.convert.join.noconditionaltask=false")   #
    #################################################################################################

    # If there is a truncate determine its sequence, otherwise prepare a delete
    if truncates > 0:
        options.connections.hive.cursor.execute(
            f"SELECT MAX(`hvr_change_sequence`) FROM {options.connections.hive.database}.`{src_tbl.tbl_name}` WHERE `hvr_change_op` = 5"
        )
        trunc_seq = options.connections.hive.cursor.fetchone()[0]
    else:
        trunc_seq = None
        if options.isdeleted:
            set_clauses = [f"`{options.isdeleted}` = 1"]
            if options.integ_tstamp:
                set_clauses.append(f"`{options.integ_tstamp}` = bur_.`hvr_change_time`")
            set_clause = ", ".join(set_clauses)
            delete_merge = f"MERGE INTO `{tgt_tbl.tbl_name}` AS bas_ \
                    USING ( \
                    SELECT * FROM ( \
                        SELECT *, \
                        ROW_NUMBER() OVER (PARTITION BY {key_partition} ORDER BY `hvr_change_sequence` DESC) AS rn \
                        FROM `{src_tbl.tbl_name}` \
                        WHERE `hvr_change_op` IN (0,3,4,10,13,20,30) \
                    ) t WHERE rn = 1 \
                ) AS bur_ ON ({on_clause}) \
                WHEN MATCHED AND bur_.`hvr_change_op` IN (0,10,20,30) THEN UPDATE SET {set_clause} \
                WHEN MATCHED AND bur_.`hvr_change_op` IN (3,4,13) THEN DELETE"
        else:
            delete_merge = f"MERGE INTO `{tgt_tbl.tbl_name}` AS bas_ \
                            USING ( \
                            SELECT * FROM ( \
                                SELECT *, \
                                ROW_NUMBER() OVER (PARTITION BY {key_partition} ORDER BY `hvr_change_sequence` DESC) AS rn \
                                FROM `{src_tbl.tbl_name}` \
                                WHERE `hvr_change_op` IN (0,3,4,10,13,20,30) \
                            ) t WHERE rn = 1 \
                        ) AS bur_ ON ({on_clause}) \
                        WHEN MATCHED THEN DELETE"

        if dels + bef_upd > 0:
            LOGGER.debug(f"Executing: \n {delete_merge}")
            options.connections.hive.cursor.execute(delete_merge)
            LOGGER.info(f"Integrated {dels + bef_upd} delete(s) ({dels} deletes, {bef_upd} before update) for the table `{tgt_tbl.tbl_name}`")
    
    seq_filter = f"AND `hvr_change_sequence` > '{trunc_seq}'" if trunc_seq else ""

    if truncates > 0:
        # Refresh stats if there was a truncate, to only log post truncate changes
        options.connections.hive.cursor.execute(f"""
            SELECT
                COUNT(CASE WHEN `hvr_change_op` IN (0,10,20,30)          THEN 1 END),
                COUNT(CASE WHEN `hvr_change_op` IN (3,4,13)              THEN 1 END),
                COUNT(CASE WHEN `hvr_change_op` IN (1,21,11,31,41,51)    THEN 1 END),
                COUNT(CASE WHEN `hvr_change_op` IN (2,22,12,32,42,52)    THEN 1 END)
            FROM {options.connections.hive.database}.`{src_tbl.tbl_name}`
            WHERE 1=1
            {seq_filter}
            """)
        dels, bef_upd, ins, aft_upd = options.connections.hive.cursor.fetchone()
    
    # Hive's MERGE statement doesn't support an explicit column list on the INSERT
    # clause (only `WHEN NOT MATCHED THEN INSERT VALUES (...)` is valid) - the values
    # must be positional and cover every column of the target table, in its defined
    # order, with the default partition column (if any) last.
    def _insert_value_expr(col):
        if col in insert_cols:
            return f"bur_.`{col}`"
        if options.isdeleted and col == options.isdeleted:
            return "0"
        if options.integ_tstamp and col == options.integ_tstamp:
            return "bur_.`hvr_change_time`"
        return "NULL"

    # Hive's schema order is: regular columns first, manual partition columns last
    part_cols = _manual_partition_keys(tgt_tbl.tbl)
    ordered_cols = [c for c in tgt_tbl.col_dict if c not in part_cols] \
                 + [c for c in part_cols if c in tgt_tbl.col_dict]
    insert_values_list = ", ".join(_insert_value_expr(c) for c in ordered_cols)
    # No suffix removal is needed here compared to the insert as merge is always done on the main target
    if has_default_partition(tgt_tbl.tbl):
        insert_values_list += ", CAST(bur_.`hvr_change_time` AS DATE)"

    # Non-key columns get refreshed on a key match instead of being blindly inserted again.
    # partition_date and manual partition columns are excluded: Hive does not allow MERGE/UPDATE to change a partition column.
    update_set_clauses = [f"`{c}` = bur_.`{c}`" for c in insert_cols if c not in keys and c not in part_cols]
    if options.isdeleted and options.isdeleted in tgt_tbl.col_dict:
        update_set_clauses.append(f"`{options.isdeleted}` = 0")
    if options.integ_tstamp and options.integ_tstamp in tgt_tbl.col_dict:
        update_set_clauses.append(f"`{options.integ_tstamp}` = bur_.`hvr_change_time`")
    when_matched_clause = f"WHEN MATCHED THEN UPDATE SET {', '.join(update_set_clauses)} " if update_set_clauses else ""

    # Prepare insert/update merge, with optional filter on truncate sequence to only process post truncate changes.
    # A MERGE (instead of a plain INSERT) is required so that rows whose key already exists in the target
    # (e.g. a retried burst, or an update without a matching before-image delete) are updated in place rather
    # than inserted as duplicates.
    insert_merge = f"MERGE INTO `{tgt_tbl.tbl_name}` AS bas_ \
                    USING ( \
                        SELECT * FROM ( \
                            SELECT *, \
                                ROW_NUMBER() OVER (PARTITION BY {key_partition} ORDER BY `hvr_change_sequence` DESC) AS rn \
                                FROM `{src_tbl.tbl_name}` \
                                WHERE 1=1 \
                                {seq_filter} \
                            ) latest \
                        WHERE latest.rn = 1 \
                        AND `hvr_change_op` in (1, 21, 11, 31, 41, 51, 2, 22, 12, 32, 42, 52) \
                    ) AS bur_ ON ({on_clause}) \
                    {when_matched_clause}\
                    WHEN NOT MATCHED THEN INSERT VALUES ({insert_values_list})"

    # Execute truncate if needed
    if truncates > 0:
        options.connections.hive.cursor.execute(f"TRUNCATE TABLE `{tgt_tbl.tbl_name}`")
        LOGGER.info(f"Integrated {truncates} truncate for the table `{tgt_tbl.tbl_name}`.")

    if ins + aft_upd > 0:
        # Execute insert/update merge
        LOGGER.debug(f"Executing: \n {insert_merge}")
        options.connections.hive.cursor.execute(insert_merge)
        LOGGER.info(f"Integrated {ins+aft_upd} insert(s) for the table `{tgt_tbl.tbl_name}` ({ins} insert(s) and {aft_upd} after update(s))")
    
    if truncates > 0:
        # Post truncate we only need to delete real deletes as before-updates are handled by the truncate
        # In case a record was inserted and also updated post-truncate, again no need to delete the before insert as 
        # only the after update will take effect due to the row_number logic in the insert statement.
        if options.isdeleted:
            set_clauses = [f"`{options.isdeleted}` = 1"]
            if options.integ_tstamp:
                set_clauses.append(f"`{options.integ_tstamp}` = bur_.`hvr_change_time`")
            set_clause = ", ".join(set_clauses)
            post_truncate_delete_merge = f"MERGE INTO `{tgt_tbl.tbl_name}` AS bas_ \
                        USING ( \
                        SELECT * FROM ( \
                            SELECT *, \
                                ROW_NUMBER() OVER (PARTITION BY {key_partition} ORDER BY `hvr_change_sequence` DESC) AS rn\
                            FROM `{src_tbl.tbl_name}` \
                            WHERE `hvr_change_sequence` > '{trunc_seq}' \
                        ) t \
                        WHERE rn = 1 \
                        AND `hvr_change_op` IN (0,10,20,30) \
                        ) AS bur_ ON ({on_clause}) \
                        WHEN MATCHED THEN UPDATE SET {set_clause}"
        else:
            post_truncate_delete_merge = f"MERGE INTO `{tgt_tbl.tbl_name}` AS bas_ \
                        USING ( \
                        SELECT * FROM ( \
                            SELECT *, \
                                ROW_NUMBER() OVER (PARTITION BY {key_partition} ORDER BY `hvr_change_sequence` DESC) AS rn\
                            FROM `{src_tbl.tbl_name}` \
                            WHERE `hvr_change_sequence` > '{trunc_seq}' \
                        ) t \
                        WHERE rn = 1 \
                        AND `hvr_change_op` IN (0,10,20,30) \
                        ) AS bur_ ON ({on_clause}) \
                        WHEN MATCHED THEN DELETE"
        if dels > 0:
            LOGGER.debug(f"Executing: \n {post_truncate_delete_merge}")
            options.connections.hive.cursor.execute(post_truncate_delete_merge)
            LOGGER.info(f"Integrated {dels} delete(s) for the table `{tgt_tbl.tbl_name}` ({dels} delete(s))")

    options.connections.hive.cursor.execute(f"TRUNCATE TABLE `{src_tbl.tbl_name}`")
    LOGGER.debug(f"Truncated burst table `{src_tbl.tbl_name}`")

def drop_and_recreate(spec: Tablespec):
    
    ext_int = 'external' if spec.tbl_name.endswith('__x') or spec.tbl_name.endswith('__bx') else 'internal' 
    LOGGER.debug(f"Dropping {ext_int} table {spec.tbl_name} if exists")
    options.connections.hive.cursor.execute(f'''DROP TABLE IF EXISTS `{options.connections.hive.database}`.`{spec.tbl_name}`''')
    LOGGER.info(f"Dropped table {spec.tbl_name}")
    LOGGER.debug(f"Creating {ext_int} table for {spec.tbl_name}")
    LOGGER.debug(f"Create statement:\n{spec.create_stmt}")
    options.connections.hive.cursor.execute(spec.create_stmt)
    LOGGER.info(f"Created {ext_int} table {spec.tbl_name}")
    
def compare_definition(spec: Tablespec) -> int:
    '''
    Compares the database column definitions against HVR.
    Returns:
    0 - Table definitions match. NOOP
    1 - Table doesn't exist - CREATE
    2 - Definition mismatch - DROP & RECREATE
    '''
    
    if table_exists(options.connections.hive.database, spec.tbl_name):
        db_cols = describe_table(options.connections.hive.database, spec.tbl_name)
    
        spec_cols = {c.lower(): v for c, v in spec.col_dict.items()}
        db_cols_l = {c.lower(): t for c, t in db_cols.items()}
        for col, dtype in db_cols_l.items():
            if col in spec_cols:
                if dtype == spec_cols[col].split(' ')[0]: # Compare only the base data type, ignore additional attributes like NOT NULL for this check
                    continue
                else:
                    LOGGER.warning(f"Table {spec.tbl_name} has to be dropped and recreated due to data type mismatch: {col}: {dtype} != {spec_cols[col]}")
                    return 2
            elif col == 'partition_date': # Ignore partition column, as it will not be part of the HVR definition
                continue
            elif col in options.partition_keys: # Ignore partition column, as it will not be part of the HVR definition
                continue
            else:
                LOGGER.warning(f"Table {spec.tbl_name} has to be dropped and recreated due to column mismatch: {col} not in HVR definition")
                return 2
        for col in spec_cols:
            if col not in db_cols_l:
                LOGGER.warning(f"Table {spec.tbl_name} missing column {col}, recreating")
                return 2
                    
        LOGGER.debug(f"Table {spec.tbl_name} definition matches, no recreation needed")
        return 0
    else:
        LOGGER.info(f"Table {spec.tbl_name} does not exist")
        return 1

def process_table(tbl, refr: bool = False, recreate: bool = False):
    
    tbl_ext = create_table(tbl, burst=False, internal=False)
    tbl_ext_burst = create_table(tbl, burst=True, internal=False)
    tbl_int = create_table(tbl, burst=False, internal=True)
    tbl_int_burst = create_table(tbl, burst=True, internal=True)
    
    if refr:
        if recreate:
            LOGGER.info(f"Agent was called with option `-r`. Table `{tbl}` will be dropped and recreated.")
            drop_and_recreate(tbl_ext)
            drop_and_recreate(tbl_int)
            drop_and_recreate(tbl_ext_burst)
            drop_and_recreate(tbl_int_burst)
        else:
            for t in [tbl_ext, tbl_int, tbl_ext_burst, tbl_int_burst]:
                compare_result = compare_definition(t)
                if compare_result == 1:
                    LOGGER.debug(f"Create statement:\n{t.create_stmt}")
                    options.connections.hive.cursor.execute(t.create_stmt)
                    LOGGER.info(f"Created table {t.tbl_name}")
                elif compare_result == 2:
                    drop_and_recreate(t)
                elif compare_result == 0:
                    continue
                else:
                    LOGGER.warning(f"Unexpected compare result: {compare_result}")
                    continue
                
    else:
        for t in [tbl_ext_burst, tbl_int_burst]:
                compare_result = compare_definition(t)
                if compare_result == 1:
                    LOGGER.debug(f"Create statement:\n{t.create_stmt}")
                    options.connections.hive.cursor.execute(t.create_stmt)
                    LOGGER.info(f"Created table {t.tbl_name}")
                elif compare_result == 2:
                    drop_and_recreate(t)
                elif compare_result == 0:
                    continue
                else:
                    LOGGER.warning(f"Unexpected compare result: {compare_result}")
                    continue

    # Truncate burst/internal table before loading:
    # - On refresh (no recreate): internal table already exists and may have leftover data
    # - On integrate: burst table must be clean before loading from external
    if refr and not recreate:
        options.connections.hive.cursor.execute(f"TRUNCATE TABLE `{tbl_int.tbl_name}`")
        LOGGER.debug(f"Truncated table {tbl_int.tbl_name} before insert")
    if not refr:
        options.connections.hive.cursor.execute(f"TRUNCATE TABLE `{tbl_int_burst.tbl_name}`")
        LOGGER.debug(f"Truncated table {tbl_int_burst.tbl_name} before insert")
    
    if refr:
        LOGGER.debug(f"Inserting data into '{tbl_int.tbl_name}' from '{tbl_ext.tbl_name}'")
        options.connections.hive.cursor.execute(insert_data(tbl_ext, tbl_int))
        LOGGER.info(f"Data inserted into '{tbl_int.tbl_name}'")
    else:
        LOGGER.debug(f"Inserting data into '{tbl_int_burst.tbl_name}' from '{tbl_ext_burst.tbl_name}'")
        options.connections.hive.cursor.execute(insert_data(tbl_ext_burst, tbl_int_burst))
        LOGGER.info(f"Data inserted into '{tbl_int_burst.tbl_name}'")
    
    if not refr:
        LOGGER.info(f"Merging data from {tbl_int_burst.tbl_name} into {tbl_int.tbl_name}")
        if not table_exists(options.connections.hive.database, tbl_int.tbl_name):
            LOGGER.error(f"Target base table {tbl_int.tbl_name} doesn't exist.")
            raise ValueError(f"Target base table {tbl_int.tbl_name} doesn't exist.")
        merge_data(tbl_int_burst, tbl_int)
    
    LOGGER.info(f"Archiving files on HDFS for table {tbl}")
    archive_files(tbl)

def main():
    
    # These set of statements are ran by HVR 5 as well when creating ACID tables. If these are already turned on we can skip, but leave this here in case we need it.
    # options.connections.hive.cursor.execute('''SET hive.support.concurrency=true''')
    # options.connections.hive.cursor.execute('''SET hive.exec.dynamic.partition.mode=nonstrict''')
    # options.connections.hive.cursor.execute('''SET hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager''')
    # options.connections.hive.cursor.execute('''SET hive.lazysimple.extended_boolean_literal=true''')
    try:
        if options.mode not in ['refr_write_end', 'integ_end']:
            return
        else:
            tbls = options.tables
            LOGGER.info(f"Table(s) to process: {tbls}")
            cols = options.columns
            LOGGER.debug(f"Column names: {cols}")
            if options.staging_db != '':
                    LOGGER.debug(f"Staging DB location set to: {options.staging_db}")
            LOGGER.debug(f"File names: {options.files}")
            
            archive_stale_files()

            if options.mode == 'refr_write_end':
                LOGGER.info("HVR refresh to HDFS completed, starting agent processing")
                for tbl in tbls:
                    LOGGER.info(f"Processing table: {tbl}")
                    process_table(tbl, refr=True, recreate=options.recreate_tables_on_refresh)

            if options.mode == 'integ_end':
                LOGGER.info("HVR integrate to HDFS completed, starting agent processing")
                for tbl in tbls:
                    LOGGER.info(f"Processing table: {tbl}")
                    process_table(tbl, refr=False)
    finally:
        options.connections.hive.close_connection()
        LOGGER.debug("Hive connection closed")
    LOGGER.info(f"Agent run successfully completed")
    
if __name__ == "__main__":
    if sys.argv[1] in ['refr_write_end', 'integ_end']: 
        options = process_args(sys.argv)
        if not options:
            sys.exit(0)
        main()
