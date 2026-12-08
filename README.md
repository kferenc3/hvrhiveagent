[![codecov](https://codecov.io/gh/kferenc3/hvrhiveagent/branch/main/graph/badge.svg?token=ECR5ZZSWTG)](https://codecov.io/gh/kferenc3/hvrhiveagent)

# HVR Hive Agent

`hvrhiveagent` is a lightweight AgentPlugin that refreshes and integrates HVR data into Hive ACID tables staged on HDFS. The agent authenticates against an HVR hub through an encrypted connection string, connects to Hive via `pyhive` (using a custom SSL-aware transport wrapper in `hiveconn.py`), and orchestrates HDFS file handling through `pyarrow`.

## Features
- Integrate HVR changes into Hive ACID tables (ORC, bucketed) with `MERGE`: inserts, updates, deletes and truncates, designed to be safe to retry.
- Refresh or recreate Hive tables from files produced in an HVR staging schema (`-r` flag forces table recreation).
- Default date-based partitioning (`-p` flag): adds a `partition_date` column derived from the integrate timestamp (`hvr_integ_tstamp`, delivered in the `hvr_change_time` column of a TimeKey channel), overridable per table via `HVR_HIVEAGENT_PARTKEYS`.
- Soft-delete support via a configurable `smallint` column (`-d [column]`, default: `hvr_is_deleted`). Deleted rows are flagged `1`, live rows are `0`.
- Integration timestamp column injection (`-t [column]`, default: `hvr_change_time`).
- Supports distribution key metadata through the `HVR_HIVEAGENT_DISTKEYS` environment variable. Bucket counts are sized automatically from the staged data volume.
- Archives processed and stale CSV files to `_hvr_archive/` in the staging location.
- Securely call the HVR Hub REST API using short-lived bearer tokens created from encrypted credentials.
- Read and write data on HDFS via the Hadoop FileSystem interface exposed by `pyarrow`.
- ZooKeeper-based HiveServer2 service discovery via `kazoo`.
- SSL-aware Hive binary transport that correctly applies CA bundles (fixing a `pyhive` limitation).
- Optional trace logging to help troubleshoot agent runs inside an HVR channel.

## Requirements
- Python 3.9 or later.
- An HVR hub with an accessible REST endpoint.
- HiveServer2 connectivity for the target Hive database and an HDFS endpoint reachable from the machine running the agent.
- The agent connects to HDFS as the Hive username from `HVR_HIVEAGENT_HIVECONNECT`, so that user needs access to the staging path. `HDFS_PORT` defaults to `9000` if not set.
- Apache Hive 3.1.3 with ACID enabled: `hive.txn.manager=org.apache.hadoop.hive.ql.lockmgr.DbTxnManager`, `hive.support.concurrency=true` and `hive.exec.dynamic.partition.mode=nonstrict`. The agent does not set these itself.
- Hive authentication: if the Hive connection string includes a password, the agent connects with LDAP over SSL (certificate and hostname are verified). Without a password it connects without authentication and without SSL. Kerberos is not supported.
- During `MERGE` the agent sets `hive.auto.convert.join=false` for its own Hive session to avoid out-of-memory errors on large burst tables.
- Query timeout: at startup the agent tries `SET hive.query.timeout.seconds=43200` (12 hours) for its own Hive session. If HiveServer2 rejects the setting (for example because it is in `hive.conf.restricted.list`), the agent logs a warning and continues **without** a client-side timeout. In that case a stuck query, such as a single hung Tez task during `MERGE`, blocks the agent indefinitely. Set `hive.query.timeout.seconds` in the HiveServer2 `hive-site.xml` instead; a value of 900–1800 seconds is enough for normal integrate cycles, and refresh runs on large tables may need more.
- RSA key pair (private + public) in PEM format for encrypting hub credentials (see [Key Management](#key-management)).

## Python Dependencies
The project depends on:

- `pyarrow`
- `pyhive`
- `requests`
- `thrift`, `thrift-sasl`, `sqlalchemy`
- `python-dotenv`
- `cryptography`
- `kazoo`
- `pytest`, `pytest-cov` for tests (dev only)

Dependencies are declared in `pyproject.toml`. Install them with `uv` (recommended for reproducibility) or with `pip` as described below.

## Installation
### Using uv (recommended)
1. **Install uv** (skip if already available):
   ```bash
   curl -LsSf https://astral.sh/uv/install.sh | sh  # or use the Windows/WSL installer
   ```
2. **Sync the environment** in the repository root:
   ```bash
   uv sync
   ```
   This creates a `.venv` directory, installs the pinned versions from `pyproject.toml` + `uv.lock`, and makes scripts available via `uv run`.
3. **Run scripts** through uv to guarantee the environment is used:
   ```bash
   uv run python hvrhiveagent.py [arguments]
   uv run python hvr_pwd_encrypt.py "<message>" $HVR_ENCRYPT_PUBKEY
   ```

### Using pip / virtualenv
1. Create and activate a virtual environment:
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Windows: .venv\Scripts\activate
   ```
2. Upgrade pip and install dependencies:
   ```bash
   pip install --upgrade pip
   pip install -e .
   ```
   The editable install (`-e`) lets you run the scripts directly from this checkout.
3. Deactivate the environment when finished with `deactivate`.

### Offline installation
For hosts without internet access, build a wheel directory on a connected machine that runs the same OS and Python 3.9, then install from it:
```bash
# connected machine
uv export --no-dev --no-hashes > requirements.txt
pip download -r requirements.txt -d wheelhouse/

# target host (as the user HVR runs the agent as)
pip install --no-index --find-links wheelhouse/ -r requirements.txt
```
Copy `wheelhouse/`, `requirements.txt`, `hvrhiveagent.py`, `hiveconn.py` and `hvr_pwd_encrypt.py` to the target host.

## Key Management
The agent never stores hub credentials in plain text. Instead it expects an RSA key pair. Use [`hvr_pwd_encrypt.py`](hvr_pwd_encrypt.py) to encrypt credentials before storing them.

1. **Generate a 2048-bit RSA key pair** (private + public in PEM format):
   ```bash
   openssl genpkey -algorithm RSA -out hvrencrypt.pem -pkeyopt rsa_keygen_bits:2048
   openssl rsa -in hvrencrypt.pem -RSAPublicKey_out -out hvrencrypt_pub.pem
   ```
   The private key must not be passphrase-protected: the agent loads it without a password.
2. **Place the keys** in a secure directory outside of version control (for example `/etc/hvr/keys`). Install them with the agent user as owner and restrict access:
   ```bash
   sudo install -o <agent-user> -g <agent-group> -m 600 hvrencrypt.pem /etc/hvr/keys/hvrencrypt.pem
   sudo install -o <agent-user> -g <agent-group> -m 644 hvrencrypt_pub.pem /etc/hvr/keys/hvrencrypt_pub.pem
   ```
3. **Point the agent to the key files** via environment variables:
   ```bash
   export HVR_ENCRYPT_PRIVKEY=/etc/hvr/keys/hvrencrypt.pem
   export HVR_ENCRYPT_PUBKEY=/etc/hvr/keys/hvrencrypt_pub.pem
   ```
   The private key must be readable only by the agent user (`chmod 600`) to prevent leaking hub credentials. The public key can be world-readable if needed but should remain outside of public repositories.
4. **Back up the keys** securely—if they are lost, encrypted HVR credentials cannot be recovered.

## Encrypting hub and database credentials with `hvr_pwd_encrypt.py`
Use the helper script to encrypt the value for `HVR_HIVEAGENT_HVRCONNECT` and `HVR_HIVEAGENT_HIVECONNECT` before storing it in the environment where the agent runs. The script takes the plaintext message and the public key path, then interactively prompts for an optional password to append.

**HVR hub connection string** (`<uri> <username> pwd|refr <secret>`):
The password/refresh token is prompted interactively and appended to the end of the encrypted string, so the message should only contain `uri`, `username` and the literal authentication switch: `pwd` for password authentication or `refr` for refresh token authentication. The switch is not the secret itself.
```bash
uv run python hvr_pwd_encrypt.py "https://hub:4341 hubuser pwd" \
    /etc/hvr/keys/hvrencrypt_pub.pem
```

**Hive connection string** (`host port database username`):
```bash
uv run python hvr_pwd_encrypt.py "hivehost 10000 default hiveuser" \
    /etc/hvr/keys/hvrencrypt_pub.pem
```
Use `zookeeper` as the host value when service discovery is via ZooKeeper.

- Wrap the message in quotes when it contains spaces.
- Encryption uses RSA PKCS#1 v1.5, so with a 2048-bit key the message plus password must stay under about 245 bytes. Passwords must not contain spaces.
- Store the resulting base64 text in a secure secret manager or shell profile, e.g. `export HVR_HIVEAGENT_HVRCONNECT='<encrypted text>'`.

## Runtime configuration
The agent consumes several environment variables. Set them in the HVR channel definition or before running the script manually:

| Variable | Required | Description |
| --- | --- | --- |
| `HVR_HIVEAGENT_HVRCONNECT` | Yes | Encrypted hub connection string. Decrypts to `<uri> <username> pwd\|refr <secret>`. |
| `HVR_HIVEAGENT_HIVECONNECT` | Yes | Encrypted Hive connection string. Decrypts to `host port database username [password]`. Use `zookeeper` as host for ZooKeeper discovery. |
| `HVR_HIVEAGENT_DATABASE` | No | Override the target database if the target is not the db used in the `HIVECONNECT` string |
| `HVR_HIVEAGENT_STAGINGDB` | Yes | Full `hdfs://hostname:port/path` URI of the channel's HDFS staging directory, which must end with the channel name, e.g. `hdfs://localhost:9000/data/hvr6/warehouse/hive_plugin/ora19_hdfs`. The agent creates the external tables on `<this path>/<table>/`. At the start of every cycle it moves any `.csv` file under this path that is not in the current cycle's file list to `_hvr_archive/`, so do not use the directory for anything else. |
| `HDFS_HOST` / `HDFS_PORT` | Yes | Hadoop NameNode host and port for `pyarrow.fs.HadoopFileSystem`. |
| `HVR_ENCRYPT_PRIVKEY` / `HVR_ENCRYPT_PUBKEY` | Yes | Absolute paths to the RSA key pair. |
| `HVR_HIVEAGENT_VERIFYSSL` | No | Unset (default): the HVR truststore `/hvr/hvr6/hvr_config/etc/cert/cm-auto-global_truststore.pem` is used for both hub and Hive. `1`: the hub is verified against the system CA store; Hive still uses the default truststore. `0`: hub certificate verification is disabled; Hive still requires the default truststore file to exist and is still verified when a password is configured. Any other value is treated as a path to a CA bundle used for both hub and Hive. |
| `HVR_HIVEAGENT_DISTKEYS` | No | `tbl:key1,key2;tbl2:key` pairs describing Hive distribution keys. |
| `HVR_HIVEAGENT_PARTKEYS` | No | `tbl:key1,key2;tbl2:key` pairs describing Hive partition keys (overrides `-p` default for specific tables). |
| `HVR_HIVEAGENT_ZOOKEEPER` | No | Comma-separated `host:port` list of ZooKeeper nodes. Required when `zookeeper` is used as the Hive host. |
| `HVR_HIVEAGENT_TRACE` | No | `0` errors/warnings only (default), `1` info, `2` debug. |

The following are standard HVR environment variables injected automatically at runtime: `HVR_HUB` (hub name used in the hub REST API URLs), `HVR_FILE_LOC`, `HVR_FILE_NAMES`, `HVR_TBL_NAMES`, `HVR_BASE_NAMES`, `HVR_TBL_KEYS`, `HVR_COL_NAMES`.

## Channel setup requirements
The agent expects the HVR channel that writes to HDFS to be set up as follows:
- **TimeKey channel.** The file replication must be configured as a TimeKey channel so the agent has access to the complete change history. HVR then adds three extra columns to every table with these default names, which the agent expects (do not rename them): `hvr_change_op`, `hvr_change_sequence` and `hvr_change_time`. They are expected in the files for both integrate and refresh. `hvr_change_time` carries the integrate timestamp (`hvr_integ_tstamp`).
- **CSV file format.** The target is an HDFS file location with CSV output. Field, line and escape characters, the null representation and the number of header lines are read from the channel's `FileFormat` action through the hub REST API. If no header setting is defined, one header line is assumed.
- **File naming.** The channel's integrate action must include the channel name in the file path, so that each table's files land in `<channel>/<table>/`:
  ```
  RenameExpression={hvr_chn_name}/{hvr_tbl_name}/{hvr_integ_tstamp}.csv
  ```
  The agent creates the external Hive tables on `<HVR_HIVEAGENT_STAGINGDB>/<table>/`, so `HVR_HIVEAGENT_STAGINGDB` must point to the channel's directory (see [Runtime configuration](#runtime-configuration)).
- **Hub access.** The hub user in `HVR_HIVEAGENT_HVRCONNECT` must be able to read the channel definition (tables, columns and actions) through the REST API.

## How it works
For every replicated table the agent maintains four Hive tables:

| Table | Type | Purpose |
| --- | --- | --- |
| `<tbl>__x` | external | Reads the CSV files in the staging location. Used on refresh. |
| `<tbl>__bx` | external | Reads the CSV files in the staging location. Used on integrate. |
| `<tbl>__b` | internal (ACID, ORC) | Burst table holding the changes of one integrate cycle. |
| `<tbl>` | internal (ACID, ORC) | The target table. |

`<tbl>` is the table's base name from `HVR_BASE_NAMES`.

**Integrate (`integ_end`):** the staged CSV files are loaded from `<tbl>__bx` into `<tbl>__b`. The agent then merges `<tbl>__b` into `<tbl>`: deletes first, then inserts and updates. If the cycle contains a truncate, the target is truncated and only changes after it are applied. Finally `<tbl>__b` is emptied and the processed files are archived.

**Refresh (`refr_write_end`):** the staged CSV files are loaded from `<tbl>__x` into `<tbl>` and the processed files are archived.

The processed CSV files are moved to `<HVR_HIVEAGENT_STAGINGDB>/_hvr_archive/` rather than deleted.

Column data types are mapped from the HVR definition to Hive types using the HVR 5 [data type mapping for Hive ACID as a target](https://fivetran.com/docs/hvr5/advanced-operations/data-type-mapping/data-type-mapping-for-hive-acid#hiveacidastarget) as a reference. Types the agent does not recognise fall back to `varchar(255)` with a warning in the log.

### Keys, partitioning and buckets
- **Clustering (distribution) keys**, in order of precedence: `HVR_HIVEAGENT_DISTKEYS`, then the distribution key columns defined in HVR, then the table's primary key, then the first column.
- **Partitioning:** tables listed in `HVR_HIVEAGENT_PARTKEYS` are partitioned by those columns. All other tables are partitioned by `partition_date` when `-p` is set, and are unpartitioned otherwise.
- **Buckets:** the target table's bucket count is set when it is created on refresh, from the size of the staged CSV files: `ceil(CSV size / 7 / 256 MB)`, rounded up to a power of 2, with a maximum of 256. Burst tables always use 1 bucket.
- **ZooKeeper discovery:** when the Hive host is `zookeeper`, the port in the connection string is ignored and one HiveServer2 instance from ZooKeeper is picked at random.

## Registering the agent in HVR
Add an `AgentPlugin` action to the channel's target location, pointing at the script in the HVR agent plugin directory. For example:
```
AgentPlugin /Command=/home/fivetran/hvr_config/plugin/agent/hvrhiveagent.py /UserArgument="-r -d hvr_is_deleted -t hvr_integ_tstamp -p"
```
`/UserArgument` carries the options described under [Running the agent](#running-the-agent).

- **Run the setup as the `hvr` user.** Install the dependencies (see [Installation](#installation)) as the user HVR runs the agent as, so the script has access to the correct Python environment when HVR invokes it.
- **Environment variables.** The variables listed under [Runtime configuration](#runtime-configuration) can be set either through a `.env` file or through HVR `Environment` actions. `Environment` actions are recommended.
- The script only does work for the `refr_write_end` and `integ_end` modes. For other modes, or for a cycle with no tables, it exits without connecting to Hive or HDFS.

## Running the agent
HVR calls the script automatically at the end of every integrate cycle and refresh, passing the mode, channel, and location as positional arguments followed by any configured args:

```bash
python hvrhiveagent.py <mode> <channel> <location> [args]
```

To invoke the script locally for debugging, set the required environment variables (see above) and run the same command manually. A `.env` file next to the script is loaded automatically; variables that are already set in the environment take precedence over values in the file. See [`.env.example`](.env.example) for a template, including the variables HVR normally injects.

| Argument | Description |
| --- | --- |
| `-r` | Drop and recreate Hive tables during refresh. |
| `-p` | Add a `partition_date` column (`CAST(hvr_change_time AS DATE)`, i.e. the date of `hvr_integ_tstamp`) as the default partition key. |
| `-d [column]` | Enable soft-delete mode. Optional column name; defaults to `hvr_is_deleted`. |
| `-t [column]` | Add a timestamp column holding the integrate timestamp (`hvr_integ_tstamp`, taken from the TimeKey `hvr_change_time` column) of the last change applied to the row. Optional column name; defaults to `hvr_change_time`. |

> **Note:** `-d` and `-t` must be passed as separate arguments. Combined short args (e.g. `-dt`) can produce unexpected results.

### Refresh behaviour
- **With `-r`:** all four tables of each replicated table are dropped and recreated on every refresh.
- **Without `-r`:** the existing tables are compared with the HVR definition. Missing tables are created, and tables whose columns or data types differ are dropped and recreated automatically. The target table is truncated before the refresh data is loaded.
- **Integrate without a prior refresh:** an integrate cycle fails with `Target base table <name> doesn't exist` if no refresh has created the target table yet.

### Failures and re-runs
Any error makes the script exit with a non-zero status, so HVR marks the job as failed and retries it, unless a Hive query hangs and no query timeout is in effect (see [Requirements](#requirements)). Tables are processed one at a time, and a table's files are archived only after its data has been loaded and merged. The merge updates rows that already exist in the target instead of inserting duplicates, so retrying a failed cycle is designed not to create duplicate rows. Tables processed before the failure stay integrated.

## Logging & troubleshooting
- Logs are emitted to stdout with timestamps and the logger name `hvrhiveagent`. Adjust verbosity with `HVR_HIVEAGENT_TRACE`.
- When API authentication fails, confirm that `HVR_ENCRYPT_PRIVKEY` points to the correct file and that it is readable by the runtime user.
- SSL issues against the hub frequently stem from missing CA bundles; provide the bundle path in `HVR_HIVEAGENT_VERIFYSSL` or temporarily set it to `0` (not recommended for production).
- `Could not set hive.query.timeout.seconds (...)` warning: the Hive server refused the session-level timeout. The agent still runs, but a hung Hive query will not be cancelled automatically. Ask the Hive administrator to configure `hive.query.timeout.seconds` server-side. The exception text in the warning shows why it was refused.

## Tests
Run the pytest suite from the repository root:

```bash
uv run pytest
# or
pytest
```

## Directory layout
- `hvrhiveagent.py` – main AgentPlugin implementation.
- `hiveconn.py` – SSL-aware `pyhive` connection wrapper (fixes silent SSL cert ignore in binary SASL transport).
- `hvr_pwd_encrypt.py` – helper for encrypting hub and Hive credentials.
- `tests/` – pytest suite, split by area (args, auth, SQL generation, table creation, archiving, etc.). CI runs it on every push and pull request via `.github/workflows` and reports coverage to Codecov.

Keep sensitive files (keys, encrypted connection strings) outside of version control. Always review permissions before deploying the agent into HVR.
