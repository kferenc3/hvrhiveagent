#!python3

################################################################################
# Resources:
#  https://github.com/dropbox/PyHive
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
#     -b           - map HVR bool to Databricks bool
#     -c <context> - name of the context used in the refresh
#     -d <name>    - name of the SoftDelete column, default is 'is_deleted'
#     -D <name>    - name of the SoftDelete column, default is 'is_deleted'
#                    if specified with "-D", the target table has this column
#     -E <envvar>  - pass an environment variable
#     -h           - downshift the target table names (HVR_BASE_NAMES)
#     -i <collist> - if '-r', these (Extra) columns are not in target
#     -l           - downshift {hvr_tbl_name} in HVR_DBRK_EXTERNAL_LOC
#     -m           - map NUMBER with prec<=10 and scale=0 to INTEGER
#     -n - use INSERT for DML inserts insetad of MERGE.   This could improve 
#          perofromance but potentially cause OOS after a refresh.  The MERGE 
#          statement is Resilient.   Tables in Databricks do not have a UK.
#     -o <name>    - name of the hvr_op column, default is 'op_type'
#     -O <name>    - name of the hvr_op column, default is 'op_type'
#                    if specified with "-O", the target table has this column
#     -p - preserve target data during refresh
#     -r - create (re-create) tables during refresh    
#     -t - target is timekey
#     -x - if HVR6, bypass SSL certificate verification
#     -w - use wasb syntax for files in adls file system
#
# ENVIRONMENT VARIABLES
#     The following environment variables are required for correct operation of
#     the agent, or influence the behavior of the agent:
#
#     HVR_FILE_LOC          (required)
#        This varibale sets a location of files to be sent
#  
#     HVR_TBL_NAMES         (required)       
#        This  variable contains list of tables
#  
#     HVR_BASE_NAMES         (required)       
#        This  variable contains list of tables
#  
#     HVR_TBL_KEYS         (required)       
#        This  variable contains list of key columns
#  
#     HVR_COL_NAMES         (required)       
#        This  variable contains list of columns
#  
#     HVR_SCHEMA            (optional)       
#        This  variable sets schema name
#    
#     HVR_FILE_NAMES        (required)
#        This  variable contains list of files transfered into HDFS.
#        If empty - intergarion process is  omitted
#
#     HVR_DBRK_ADAPT_DDL_ADD_COL (optional)
#        If set to 'on', and if script detects columns in HVR_COL_NAMES_BASE that do
#        do not exist in the target table, the script will add them to the target.
#
#     HVR_DBRK_DSN               (required, unless overridden by HVR_DBRK_CONNECT_STRING)
#        Provides the DSN for the connection to Databricks
#
#     HVR_DBRK_CONNECT_STRING    (optional)
#        If specified will be used as the connect string for the connection
#        to Databricks, if set HVR_DBRK_DSN will be ignored
#
#     HVR_DBRK_CONNECT_TIMEOUT   (optional)
#        The time, in seconds, to set the timeout in the ODBC connect call.
#
#     HVR_DBRK_DATABASE          (optional)
#        If set the script will apply all changes to this database. 
#
#     HVR_DBRK_FILESTORE_ID      (optional)
#        The access ID for the S3 cloud storage
#
#     HVR_DBRK_FILESTORE_KEY     (optional)
#        The access key for the S3 or BLOB storage
#
#     HVR_DBRK_FILESTORE_REGION  (optional)
#        The region of the S3 cloud storage
#
#     HVR_DBRK_FILESTORE_OPS     (optional)
#        Valid values:
#            'check', 'delete', 'none', '+cleanup'
#        By default the script accesses the filestore to:
#            - 'check' that the files passed in HVR_FILE_NAMES are there.  If the connector
#              was interrupted (suspend integrate), then the files might not exist when
#              the connector is restarted
#            - 'delete' the files after the table has been integrated
#        If set to '+cleanup', the connector will 'check' and 'delete'.  In addition it will
#        remove all the files found in the location during the check step that are not a part
#        of this integrate cycle for this table. Note that the '+cleanup' option is valid 
#        only for Azure filestore where HVR_DBRK_FILE_EXPR is defined and the folder defined
#        in HVR_DBRK_FILE_EXPR includes {hvr_tbl_name}.
#
#     HVR_DBRK_SKIP_TABLES       (optional)
#        If set, don't process the named tables.  Useful if a table is removed from replication
#        and integrate still calls this script with that table's info. Comma separated list.
#
#     HVR_DBRK_TIMEKEY           (optional)
#        If set to 'ON', changes are appended to target
#
#     HVR_DBRK_EXTERNAL_LOC      (optional)
#        If specified, and refresh with create table, create an external Delta table.
#
#     HVR_DBRK_UNMANAGED_BURST   (optional)
#        If set to 'ON', create the burst table as external; location pointing to
#        integrate staging folder.
#
#     HVR_DBRK_FILE_EXPR         (optional)
#        The Integrate /RenameExpression if set
#
#     HVR_DBRK_FILEFORMAT        (optional)
#        By default the script assumes CSV format.
#
#     HVR_DBRK_DELIMITER         (optional)
#        The value of /FieldSeparator from the FileFormat action, if set
#
#     HVR_DBRK_INCREMENTAL_LOAD  (optional)
#        Designed to be used where the refresh selects the set of new changes and
#        writes them to a file, a separate agent writes the changes to a burst table,
#        then this script applies the changes.  When called for refresh the script
#        runs an abbreviated integrate.
#
#        The required environment variables for this mode are:
#            HVR_HOME
#            HVR_CONFIG
#            HVR_BASE_NAMES
#            HVR_COL_NAMES_BASE
#            HVR_DBRK_DATABASE
#            HVR_DBRK_DSN
#            HVR_DBRK_TRACE
#            HVR_TBL_KEYS_BASE
#            HVR_TBL_NAMES
#
#     HVR_DBRK_LINE_SEPARATOR    (optional)
#        The value of /LineSeparator from the FileFormat action, if set
#
#     HVR_DBRK_LOAD_BURST_DELAY  (optional)
#        If set, the number of seconds that the script will wait before loading
#        the burst table after creating it.
#
#     HVR_DBRK_MERGE_DELAY       (optional)
#        If set, the number of seconds that the script will wait before merging from
#        the burst table to the target table.
#
#     HVR_DBRK_HVRCONNECT        (required for '-r' option)
#        The connection string for connecting to the HVR repository, in base64. 
#        This is the same string that is to run hvrinit or hvrrefresh from the
#        command line - the 'hubdb' part of the runtime options for many HVR 
#        commands.   
#
#     HVR_DBRK_PARTITION_<tablename> (optional)
#        Define the partition columns for <tablename>.  Note that this only affects refresh.
#
#     HVR_DBRK_REFRESH_RESTRICT  (optional)
#        If set during refresh the connector will delete from <target> where <refresh restrict>
#        instead of truncating the target table.  This option is not compatible with "-r"
#
#     HVR_DBRK_TARGET_NAMES      (optional)
#        Can be used to define the target table name.  Format is:
#           hvr_tbl_name=<name>[:hvr_tbl_name=<name>]...
#        The script supports environment variables named HVR_DBRK_TARGET_NAMES_[*] where
#        [*] indicates any substring.
#
#     HVR_DBRK_PARALLEL          (optional)
#        If set, and if running on a POSIX OS, the tables will be processed in parallel.
#
#     HVR_DBRK_TBLPROPERTIES     (optional)
#        By default the connector sets the following table properties during refresh:
#            autoOptimize.optimizeWrite = true, autoOptimize.autoCompact = true
#        If this Environment variable is set, the connector will replace the default
#        table properties settings with the configured table properties.  Note that
#        to disable the connector setting any table properties, set this Environment
#        variable to '' or "".
#
#     HVR_DBRK_SOFTDELETE_NOKEY_DUPS  (optional)
#        Use special logic to merge the deleted rows into a SoftDelete table with
#        no key (all columns are key so updates are always deletes/inserts).
#        The Environment variable takes a list of table names separated by a
#        comma.
#
#     HVR_DBRK_SOFTDELETE_NOKEY_DUPS_MODE (optionsl)
#        Used to define how deletes are modified for tables in
#        HVR_DBRK_SOFTDELETE_NOKEY_DUPS. If not defined, or set to 0, the script uses
#        a simpler merge syntax that it otherwise uses.   This, if it works, is the
#        most performant option.  If set to 1, the script selects all the deleted rows
#        into memory and then updates the target table.  The script calls the odbc
#        executemany method for this option.   If set to 2, the script also selects
#        all the deleted rows into memory and then updates the target table one row
#        at a time.  This is the least performant option, added in case of need for
#        diagnostic purposes.
#
#     HVR_DBRK_MULTIDELETE  (advanced,optional, default:'')
#        The agent supports multi-delete operations that are outputted by the
#        SAPXForm module.  A multi-delete operation has an incomplete key.  For
#        the agent to implement the multi-delete using SQL it needs to know 
#        which operations are multi-delete and which columns are missing.
#        If the "-m" option is specified then by default the hvrbigqueryagent
#        will process all deletes for tables BSEG, BSET & BSEM as soft deletes,
#        defining the where clause with all the key columns except PAGENO.
#        The HVR_GBQ_MULTIDELETE env var allows the user to configure this
#        behavior for additional tables if necessary.  
#           <tablename>:<column list>;<tablename>:<column list>; . . 
#        For example:
#           TAB1:COL77;TAB2:COL33
#
#     HVR_DBRK_TRACE             (optional)
#        Enables tracing of the AgentPlugin
#           1 - logs each step being performed
#           2 - added detail such as the exact SQL being run
#           3 - added logging of runtime environment
#           3 - trace decoding & parsing of HVR connection
#
# CHANGE_LOG
#     99/99/2025 FK: Initial release
#
################################################################################

from pyhive import hive
import pyarrow.fs as fs


HIVE_HOST = "63.178.166.42"
HIVE_DB   = "default"
CSV_FILE  = "hdfs:///data/hvr/20251012150517062-outpatient_provider.csv"
TBL       = "outpatient_provider"

def main():
    hdfs = fs.HadoopFileSystem(host='63.178.166.42', port=9000, user='ubuntu')
    # List directory contents
    for info in hdfs.get_file_info(fs.FileSelector('/data/hvr')):
        print(info.path)

    # Read file
    with hdfs.open_input_file('/data/hvr/20251012150526254-physician_visits.csv') as f:
       data = f.read()
       print(data)
    
    columns = """
        id BIGINT,
        apc STRING,
        provider_id BIGINT,
        provider_name STRING,
        provider_street_address STRING,
        provider_city STRING,
        provider_state STRING,
        provider_zip_code STRING,
        hospital_referral_region_hrr_description STRING,
        outpatient_services BIGINT,
        average_estimated_submitted_charges DOUBLE,
        average_total_payments DOUBLE
    """
    

    conn = hive.Connection(host=HIVE_HOST, port=10000, username="ubuntu", database=HIVE_DB)
    cur  = conn.cursor()
    print("Connected to Hive")
    cur.execute(f"DROP TABLE IF EXISTS {TBL}")
    print(f"Dropped table {TBL} if it existed")
    cur.execute(f"""
        CREATE TABLE {TBL} (
        {columns}
        )
        ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
        WITH SERDEPROPERTIES (
        "separatorChar" = ",",
        "quoteChar"     = '"',
        "escapeChar"    = "\\\\"
        )
        STORED AS TEXTFILE
        TBLPROPERTIES ("skip.header.line.count"="1")
    """)
    print(f"Created table {TBL}")
    # Moves (or copies, depending on HDFS permissions) the file into the table's storage location
    cur.execute(f"LOAD DATA INPATH '{CSV_FILE}' INTO TABLE {TBL}")
    print(f"Loaded data from {CSV_FILE} into table {TBL}")
    
    cur.execute(f"SELECT COUNT(*) FROM {TBL}")
    row_count = cur.fetchone()[0]
    print(f"Table {TBL} has {row_count} rows")
    cur.close()
    conn.close()



if __name__ == "__main__":
    main()
