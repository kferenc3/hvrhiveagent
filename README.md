[![codecov](https://codecov.io/gh/kferenc3/hvrhiveagent/branch/main/graph/badge.svg?token=ECR5ZZSWTG)](https://codecov.io/gh/kferenc3/hvrhiveagent)

# HVR Hive Agent

`hvrhiveagent` is a lightweight AgentPlugin that refreshes and integrates HVR data into Hive ACID tables staged on HDFS. The agent authenticates against an HVR hub through an encrypted connection string, connects to Hive via `pyhive` (using a custom SSL-aware transport wrapper in `hiveconn.py`), and orchestrates HDFS file handling through `pyarrow`.

## Features
- Refresh or recreate Hive tables from files produced in an HVR staging schema (`-r` flag forces table recreation).
- Default date-based partitioning derived from `hvr_integ_tstamp` (`-p` flag), overridable per table via `HVR_HIVEAGENT_PARTKEYS`.
- Soft-delete support via a configurable boolean column (`-d [column]`, default: `hvr_is_deleted`).
- Integration timestamp column injection (`-t [column]`, default: `hvr_change_time`).
- Securely call the HVR Hub REST API using short-lived bearer tokens created from encrypted credentials.
- Read and write data on HDFS via the Hadoop FileSystem interface exposed by `pyarrow`.
- Supports distribution key metadata through the `HVR_HIVEAGENT_DISTKEYS` environment variable.
- ZooKeeper-based HiveServer2 service discovery via `kazoo`.
- SSL-aware Hive binary transport that correctly applies CA bundles (fixing a `pyhive` limitation).
- Optional trace logging to help troubleshoot agent runs inside an HVR channel.

## Requirements
- Python 3.9 or later.
- An HVR hub with an accessible REST endpoint.
- HiveServer2 connectivity for the target Hive database and an HDFS endpoint reachable from the machine running the agent.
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
- `pytest`, `pytest-cov` for tests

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
   uv run python hvr_pwd_encrypt.py secret $HVR_ENCRYPT_PUBKEY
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

## Key Management
The agent never stores hub credentials in plain text. Instead it expects an RSA key pair. Use [`hvr_pwd_encrypt.py`](hvr_pwd_encrypt.py) to encrypt credentials before storing them.

1. **Generate a 2048-bit RSA key pair** (private + public in PEM format):
   ```bash
   openssl genpkey -algorithm RSA -out hvrencrypt.pem -pkeyopt rsa_keygen_bits:2048
   openssl rsa -in hvrencrypt.pem -RSAPublicKey_out -out hvrencrypt_pub.pem
   ```
2. **Place the keys** in a secure directory outside of version control (for example `/etc/hvr/keys`). Update ownership to the user that runs the agent and restrict access:
   ```bash
   sudo install -m 600 hvrencrypt.pem /etc/hvr/keys/hvrencrypt.pem
   sudo install -m 644 hvrencrypt_pub.pem /etc/hvr/keys/hvrencrypt_pub.pem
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
The password/refresh token is prompted interactively and appended to the end of the encrypted string so the message should only contain `uri`, `username` and the auth mode indicator (either `pwd` or `refr`).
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
- Store the resulting base64 text in a secure secret manager or shell profile, e.g. `export HVR_HIVEAGENT_HVRCONNECT='<encrypted text>'`.

## Runtime configuration
The agent consumes several environment variables. Set them in the HVR channel definition or before running the script manually:

| Variable | Required | Description |
| --- | --- | --- |
| `HVR_HIVEAGENT_HVRCONNECT` | Yes | Encrypted hub connection string. Decrypts to `<uri> <username> pwd\|refr <secret>`. |
| `HVR_HIVEAGENT_HIVECONNECT` | Yes | Encrypted Hive connection string. Decrypts to `host port database username [password]`. Use `zookeeper` as host for ZooKeeper discovery. |
| `HVR_HIVEAGENT_DATABASE` | No | Override the target database if the target is not the db used in the `HIVECONNECT` string |
| `HVR_HIVEAGENT_STAGINGDB` | Yes | HDFS location the database can access, e.g. `hdfs://hostname:port/path`. |
| `HDFS_HOST` / `HDFS_PORT` | Yes | Hadoop NameNode host and port for `pyarrow.fs.HadoopFileSystem`. |
| `HVR_ENCRYPT_PRIVKEY` / `HVR_ENCRYPT_PUBKEY` | Yes | Absolute paths to the RSA key pair. |
| `HVR_HIVEAGENT_VERIFYSSL` | No | `1` (default) verifies HTTPS/Hive SSL; `0` disables verification; a file path is used as the CA bundle. |
| `HVR_HIVEAGENT_DISTKEYS` | No | `tbl:key1,key2;tbl2:key` pairs describing Hive distribution keys. |
| `HVR_HIVEAGENT_PARTKEYS` | No | `tbl:key1,key2;tbl2:key` pairs describing Hive partition keys (overrides `-p` default for specific tables). |
| `HVR_HIVEAGENT_ZOOKEEPER` | No | Comma-separated `host:port` list of ZooKeeper nodes. Required when `zookeeper` is used as the Hive host. |
| `HVR_HIVEAGENT_TRACE` | No | `0` errors/warnings only (default), `1` info, `2` debug. |

The following are standard HVR environment variables injected automatically at runtime: `HVR_FILE_LOC`, `HVR_FILE_NAMES`, `HVR_TBL_NAMES`, `HVR_BASE_NAMES`, `HVR_TBL_KEYS`.

## Running the agent
HVR calls the script automatically at the end of every integrate cycle and refresh, passing the mode, channel, and location as positional arguments followed by any configured args:

```bash
python hvrhiveagent.py <mode> <channel> <location> [args]
```

To invoke the script locally for debugging, export the required environment variables (see above), source any `.env` file if you rely on `python-dotenv`, and run the same command manually.

| Argument | Description |
| --- | --- |
| `-r` | Drop and recreate Hive tables during refresh. |
| `-p` | Add a `partition_date` column (derived from `hvr_integ_tstamp`) as the default partition key. |
| `-d [column]` | Enable soft-delete mode. Optional column name; defaults to `hvr_is_deleted`. |
| `-t [column]` | Inject an integration timestamp column. Optional column name; defaults to `hvr_change_time`. |

> **Note:** `-d` and `-t` must be passed as separate arguments. Combined short args (e.g. `-dt`) can produce unexpected results.

## Logging & troubleshooting
- Logs are emitted to stdout with timestamps and the logger name `hvrhiveagent`. Adjust verbosity with `HVR_HIVEAGENT_TRACE`.
- When API authentication fails, confirm that `HVR_ENCRYPT_PRIVKEY` points to the correct file and that it is readable by the runtime user.
- SSL issues against the hub frequently stem from missing CA bundles; provide the bundle path in `HVR_HIVEAGENT_VERIFYSSL` or temporarily set it to `0` (not recommended for production).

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
- `tests/test_hvrhiveagent.py` – automated test suite.

Keep sensitive files (keys, encrypted connection strings) outside of version control. Always review permissions before deploying the agent into HVR.
