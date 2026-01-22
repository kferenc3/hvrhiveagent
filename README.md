# HVR Hive Agent

`hvrhiveagent` is a lightweight AgentPlugin that refreshes and integrates HVR data into Hive ACID tables that are staged on HDFS. The agent authenticates against an HVR hub through an encrypted connection string, connects to Hive via `pyhive`, and orchestrates HDFS file handling through `pyarrow`.

## Features
- Refresh or recreate Hive tables from files produced in an HVR staging schema (`-r` flag forces table recreation).
- Securely call the HVR Hub REST API using short‑lived bearer tokens created from encrypted credentials.
- Read and write data on HDFS via the Hadoop FileSystem interface exposed by `pyarrow`.
- Supports distribution key metadata through the `HVR_HIVEAGENT_DISTKEYS` environment variable.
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
- `cryptography`, `rsa`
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
   uv run python hvrhiveagent.py --help
   uv run python hvr_pwd_encrypt.py secret $HVR_ENCRYPT_PRIVKEY $HVR_ENCRYPT_PUBKEY
   ```

### Using pip / virtualenv
1. Create and activate a virtual environment:
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Windows: .venv\\Scripts\\activate
   ```
2. Upgrade pip and install dependencies:
   ```bash
   pip install --upgrade pip
   pip install -e .
   ```
   The editable install (`-e`) lets you run the scripts directly from this checkout.
3. Deactivate the environment when finished with `deactivate`.

## Key Management
The agent never stores hub credentials in plain text. Instead it expects an RSA key pair to encrypt or decrypt the connection string via the helper in [`hvr_pwd_encrypt.py`](hvr_pwd_encrypt.py).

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
Use the helper script to encrypt the value for `HVR_HIVEAGENT_HVRCONNECT` and `HVR_HIVEAGENT_HIVECONNECT` before storing it in the environment where the agent runs.

```bash
uv run python hvr_pwd_encrypt.py "https://hub:4341 hubuser pwd mypassword" \
    /etc/hvr/keys/hvrencrypt.pem /etc/hvr/keys/hvrencrypt_pub.pem
```
- The command above encrypts the string `<uri> <username> pwd <password>` using the public key. Wrap the entire string in quotes when it contains spaces.
- Store the resulting base64 text in a secure secret manager or shell profile, e.g. `export HVR_HIVEAGENT_HVRCONNECT='<encrypted text>'`.
- To decrypt a previously encrypted value (for example, to confirm the content), use the `-d` flag:
  ```bash
  uv run python hvr_pwd_encrypt.py -d '<encrypted text>' \
      /etc/hvr/keys/hvrencrypt.pem /etc/hvr/keys/hvrencrypt_pub.pem
  ```
For `HVR_HIVEAGENT_HIVECONNECT` the format should be `host port database username password`. In case of zookeper as the service discovery mode, the host should be `zookeper` in the string.
  ```bash
  uv run python hvr_pwd_encrypt.py "host port database username password" \
     /etc/hvr/keys/hvrencrypt.pem /etc/hvr/keys/hvrencrypt_pub.pem
  ``` 

## Runtime configuration
The agent consumes several environment variables. Set them in the HVR channel definition or before running the script manually:

| Variable | Required | Description |
| --- | --- | --- |
| `HVR_HIVEAGENT_HVRCONNECT` | Yes | Base64 text returned by `hvr_pwd_encrypt.py`. Decrypts to `<uri> <hubname> <username> pwd|refr <secret>` |
| `HVR_HIVEAGENT_VERIFYSSL` | No | `1` (default) verifies HTTPS certificates when calling the hub; set `0` only for testing. |
| `HVR_HIVEAGENT_STAGINGDB` | Yes | HDFS location the database can access, e.g. `hdfs://hostname:port/path`. |
| `HVR_HIVEAGENT_DISTKEYS` | No | `tbl:key1,key2;tbl2:key` pairs describing distribution keys. |
| `HVR_HIVEAGENT_HIVECONNECT` | Yes | Base64 text returned by `hvr_pwd_encrypt.py`. Decrypts to `host port database username [password]` where password is optional. Host should be zookeper if the service discovery is zookeeper |
| `HVR_HIVEAGENT_ZOOKEEPER` | No | Only mandatory if the host provided in the hive connection string is zookeeper. The value is a comma separated list of host:port entries |
| `HDFS_HOST` / `HDFS_PORT` | Yes | Hadoop NameNode host and port for `pyarrow.fs.HadoopFileSystem`. |
| `HVR_HIVEAGENT_TRACE` | No | `0` (default) for info logs, `1` for warnings, `2` for debug traces. |
| `HVR_ENCRYPT_PRIVKEY` / `HVR_ENCRYPT_PUBKEY` | Yes | Absolute paths to the RSA key pair used by the agent. |

## Running the agent
Invoke the script the same way HVR calls custom agents:

```bash
python hvrhiveagent.py <mode> <location> <channel> [args]
```

- `mode` is the agent phase (for example `Capture`, `Integrate`, `Refresh`).
- `location` is the location name configured in HVR (e.g. `HIVE`).
- `channel` is the channel name.
- Extra arguments include `-r` to drop and recreate tables during refresh runs.

Before running manually, export the required environment variables (see above) and source any `.env` file if you rely on `python-dotenv`.

## Logging & troubleshooting
- Logs are emitted to stdout with timestamps and the logger name `hvrhiveagent`. Adjust verbosity with `HVR_HIVEAGENT_TRACE`.
- When API authentication fails, confirm that `HVR_ENCRYPT_PRIVKEY` points to the correct file and that it is readable by the runtime user.
- SSL issues against the hub frequently stem from missing CA bundles; verify certificates or temporarily set `HVR_HIVEAGENT_VERIFYSSL=0` (not recommended for production).

## Tests
Run the pytest suite from the repository root:

```bash
uv run pytest
# or
pytest
```

## Directory layout
- `hvrhiveagent.py` – main AgentPlugin implementation.
- `hvr_pwd_encrypt.py` – helper for encrypting/decrypting hub credentials.
- `tests/` – placeholder for automated tests.

Keep sensitive files (keys, encrypted connection strings) outside of version control. Always review permissions before deploying the agent into HVR.
