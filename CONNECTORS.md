# Connectors and integrations

The base `coldctl` agent talks to databases through separate connector executables:
`coldctl-connector-postgres`, `coldctl-connector-mysql`,
`coldctl-connector-mongodb` and `coldctl-connector-sqlserver`. Release builds run only signed, installed connector
packages (`coldctl connector registry`, `coldctl connector install`); see
[RELEASING.md](RELEASING.md). Install only the connectors you need.

## PostgreSQL

For a managed PostgreSQL service with a private CA, load its PEM certificate
contents into an environment variable and reference it when adding the source:

```powershell
$env:COLDCTL_POSTGRES_CA = Get-Content 'C:\certificates\provider-ca.pem' -Raw
coldctl source add postgres --name managed-pg --url 'postgres://reader@db.example.com:5432/app?sslmode=require' --password-env PG_PASSWORD --tls-ca-env COLDCTL_POSTGRES_CA
coldctl source test managed-pg
```

Only the environment variable name is saved. Supply the same variable to the
worker on each restart. The variable contains PEM text, not a filename. Bundles
may contain multiple certificates, up to 64 KiB. A configured bundle supplies
the source's trusted roots without modifying the operating system's trust store;
without a bundle, system roots remain the default. Hostname and certificate
verification stay enabled. Custom CAs cannot be combined with `sslmode=disable`.
Both password-free `--url` and full credential `--url-env` sources support this.

Use an updated agent and PostgreSQL connector together. The connector advertises
`postgres-ca-v1` and requires host support for `safe-diagnostics-v1`; an older
connector is rejected when custom CA configuration would otherwise be ignored.
Existing source configurations without CA references remain compatible.
TLS trust failures, malformed CA bundles, database connectivity failures and
unsupported PostgreSQL equality-filter types have distinct, sanitized errors.
Policy `--equals-column` still supports text/varchar/char only; this change
improves its error message rather than adding numeric equality filtering.

Database commands now require the separate `coldctl-connector-postgres` executable.
For development, run `cargo build --workspace`, set
`COLDCTL_ALLOW_UNVERIFIED_CONNECTOR=1`, then set `COLDCTL_POSTGRES_CONNECTOR` to its
absolute path. This escape hatch exists only in debug builds; release builds refuse
unverified connector executables and accept only signed, installed packages. Existing source/password environment references
continue to work. See [CONTRIBUTING.md](CONTRIBUTING.md) for the local
development loop and tests. For signed packages and offline bundles, see
[RELEASING.md](RELEASING.md) and the [online documentation](https://www.coldctl.com/docs).

## MySQL

MySQL 8.4/InnoDB support is available as the separate `coldctl-connector-mysql`
executable. It supports discovery, analysis, bounded export/resume, unsigned keys,
and transactional restore into a separate MySQL database. Run `coldctl init` to
upgrade existing state before adding MySQL sources. See the [online documentation](https://www.coldctl.com/docs) for setup,
supported types, privileges and verification. PostgreSQL remains compatible.

MySQL `source discover <source>` reports visible foreign keys, ordered child/parent
column mappings, and `ON DELETE` / `ON UPDATE` actions in table and JSON output.
Archive plans warn about incoming references. Discovery is advisory: privileges
can hide relationships, and undeclared application relationships are not detected.

MySQL single-job deletion blocks every incoming foreign key. See
[verified source deletion](DELETION.md) for deletion locking and coordinated
parent-child policies.

## MongoDB

MongoDB 8.0 replica-set support is available as the separate
`coldctl-connector-mongodb` executable, with raw BSON archives and transactional
restore. See the [online documentation](https://www.coldctl.com/docs) for setup, limits and qualification.

## SQL Server

SQL Server 2019 and 2022 (any edition) and Azure SQL Database or Managed Instance
are supported by the separate `coldctl-connector-sqlserver` executable. It covers
`source test`, `source discover` (including foreign keys), `analyze`, bounded
archive export, resume and verification, transactional restore into a separate
database, verified source deletion ([DELETION.md](DELETION.md#sql-server)),
coordinated table groups with automatic child selection, recurring archives and
recurring groups ([SCHEDULER.md](SCHEDULER.md)), live-values archive and deletion,
and size observations with online reclaim (`archive outcomes`, `archive reclaim`).
Run `coldctl init` to upgrade existing state before adding SQL Server sources.

```bash
coldctl source add sqlserver --name sales --url 'sqlserver://coldctl_reader@db.example.com:1433/sales' --password-env MSSQL_PASSWORD
coldctl source test sales
```

- **Sign-in:** `--auth` selects the method (default `sql`). Azure SQL gateway
  redirects are followed. Secrets are referenced by environment variable name and
  never stored; Microsoft Entra ID tokens are requested by coldctl itself just
  before it connects and handed to the connector over its private pipe.

  | `--auth` | Credentials | Notes |
  |---|---|---|
  | `sql` | user in the URL, `--password-env` | SQL Server login |
  | `entra-service-principal` | `--tenant-id`, `--client-id`, `--client-secret-env` | Entra ID application with a client secret |
  | `entra-managed-identity` | optional `--client-id` | Azure VM, App Service, Functions or Container Apps identity; `--client-id` picks a user-assigned identity |
  | `entra-workload-identity` | `AZURE_FEDERATED_TOKEN_FILE`; tenant and client from `--tenant-id`/`--client-id` or `AZURE_TENANT_ID`/`AZURE_CLIENT_ID` | for example AKS workload identity |
  | `entra-azure-cli` | the account signed in with `az login` | interactive and development use |
  | `entra-access-token` | `--access-token-env` | a token you obtained for `https://database.windows.net/` |
  | `windows-integrated` | the current Windows account (Kerberos or NTLM) | Windows connector only |
  | `windows` | `DOMAIN\user` in the URL (`DOMAIN%5Cuser`), `--password-env` | Windows connector only |

  Entra ID and integrated sign-in take a URL without a user, and Entra ID requires
  TLS. The database user must exist for the identity, for example
  `CREATE USER [app-name] FROM EXTERNAL PROVIDER`. Tokens are valid for about an
  hour; each connector process signs in once, so start very long jobs with SQL or
  managed identity sign-in, or resume them. US Government and China cloud server
  names get their own token audience, and `AZURE_AUTHORITY_HOST` overrides the
  sign-in host.

  ```bash
  coldctl source add sqlserver --name sales --url 'sqlserver://myserver.database.windows.net/sales' --auth entra-managed-identity
  coldctl source add sqlserver --name sales --url 'sqlserver://myserver.database.windows.net/sales' \
    --auth entra-service-principal --tenant-id TENANT_GUID --client-id APP_GUID --client-secret-env SQL_APP_SECRET
  ```
- **TLS:** required by default, with the server certificate and host name
  verified against the system trust store. `--tls-ca-env` adds one PEM
  certificate (the issuing root or intermediate); bundles with more than one
  certificate are refused because the driver would read only the first.
  `sslmode=disable` turns encryption off entirely; Azure SQL refuses it.
- **Privileges:** reading needs `db_datareader` (or `SELECT` on the archived
  tables). Restore needs `CREATE TABLE` in the target database and `ALTER`,
  `SELECT`, `INSERT` and `UPDATE` on the target schema. Deletion needs `SELECT`
  and `DELETE` on the table plus `VIEW DEFINITION` on the database, and refuses
  tables with triggers or any incoming foreign key.
- **Tables:** a local user table with a single `TINYINT`, `SMALLINT`, `INT` or
  `BIGINT` primary key. Policy `--schema` is the SQL Server schema (for example
  `dbo`); the database comes from the source URL. The time column must be
  `DATE`, `DATETIME`, `SMALLDATETIME`, `DATETIME2` or `DATETIMEOFFSET`; values
  without an offset are compared as UTC. `--equals-column` supports character
  columns only.
- **Types:** integers, `BIT`, `DECIMAL`/`NUMERIC`, `MONEY`/`SMALLMONEY`, `REAL`,
  `FLOAT`, the date and time types above plus `TIME`, `CHAR`/`VARCHAR`/`NCHAR`/
  `NVARCHAR` (including `MAX`, with their collations), `BINARY`/`VARBINARY`
  (including `MAX`) and `UNIQUEIDENTIFIER`. Tables with `XML`, `SQL_VARIANT`,
  `ROWVERSION`, spatial, `HIERARCHYID`, deprecated `TEXT`/`NTEXT`/`IMAGE`,
  computed, generated-always or column-set columns are refused. Values are
  rendered to text by the server with fixed styles, binary as hex, and every
  restored batch is read back and compared before it commits. Rows larger than
  30,000 stored bytes are refused, never truncated.
- **Archives:** SQL Server archives use manifest format 5. Standalone recovery,
  import and Archive Gateway accept it.
- **Analyze:** age estimates come from existing statistics histograms
  (`sys.dm_db_stats_histogram`) on the time column; no rows are scanned. Without
  statistics on that column, or without `SELECT` on it, the older share is
  reported as unknown.
- **Groups:** `archive group-run` and `group-delete` (and recurring groups) work as for
  MySQL and PostgreSQL. Child selection uses session temporary tables and needs no
  extra permission. Group deletion needs `SELECT` and `DELETE` on every member plus
  `VIEW DEFINITION`; see [DELETION.md](DELETION.md#sql-server).
- **Recurring:** requires `--source-stability quiescent-copy` or `live-values`,
  and an S3, Azure Blob or Google Cloud Storage destination.
- **Live values:** `--source-stability live-values` archives a single table that may
  keep changing; deletion defers rows that changed or are no longer eligible. It
  needs `DELETE` on the table and `VIEW DEFINITION`, and refuses triggers and
  incoming foreign keys.
- **Outcomes and reclaim:** deletion records reserved table and index bytes before
  and after (`archive outcomes`), plus free space inside data pages when the login
  has `VIEW DATABASE STATE`. `archive reclaim` runs
  `ALTER INDEX ... REORGANIZE WITH (LOB_COMPACTION = ON)` one index at a time within
  the given window. It is online on every edition, keeps completed work if stopped,
  needs `ALTER` on the table, and makes space reusable inside the database; data
  files are never shrunk. Heap tables are refused. If the window ends while an
  index is being reorganized, the result is `window_expired_inspect_required`:
  check `sys.dm_exec_requests` before acknowledging.
- **Azure SQL serverless:** a database resuming from auto-pause briefly refuses
  connections. coldctl reports this as a retryable connectivity failure; rerun the
  same command once it is online. Batches already committed are kept.

Integration tests need disposable 2019 or 2022 servers; see the `sqlserver` job
in `.github/workflows/ci.yml` and `scripts/sqlserver_test_bootstrap.sql`.

## Oracle

The signed `coldctl-connector-oracle` package supports Oracle Database 23ai and
21c (qualified on Oracle Database Free 23ai and Oracle XE 21c) and 19c (supported,
not yet qualified here). It includes Oracle Instant Client Basic Light 23.26,
unmodified, under the Oracle Free Distribution terms
(`instantclient/BASIC_LITE_LICENSE`), so nothing else needs to be installed from
Oracle. Linux also needs the system `libaio` package (`libaio1t64` on Ubuntu
24.04 and later); Windows needs the Microsoft Visual C++ runtime.

```bash
coldctl connector install oracle --version <version>
coldctl source add oracle --name sales \
  --url 'oracle://coldctl_reader@db.example.com:2484/ORCLPDB1' --password-env ORACLE_PASSWORD
coldctl source test sales
```

- **Features:** test, discovery with foreign keys, analysis, archive with resume
  and verification, read-back-verified restore into a separate database, verified
  deletion, parent-child table groups, live values, recurring archives
  (`quiescent-copy` or `live-values`, to S3, Azure Blob or Google Cloud Storage),
  and measured outcomes with reclaim. See [DELETION.md](DELETION.md#oracle) for
  the locking and foreign-key rules.
- **Connection:** the URL path is the service name (for example `ORCLPDB1` or
  `FREEPDB1`). `--url-env` takes a full URL including the password.
- **TLS:** required by default (`sslmode=require`) over TCPS, with the server
  certificate verified against the operating system trust store and its DNS
  name matched to the host (connect by host name, not IP address). A private CA
  must be added to the operating system trust store; `--tls-ca-env` is refused
  for Oracle. `sslmode=disable` connects over plain TCP.
- **Privileges:** reading needs `CREATE SESSION` and `SELECT` on the archived
  table. Deletion also needs `DELETE` on the table and `SELECT` on `DBA_TRIGGERS`
  and `DBA_CONSTRAINTS` (for example `SELECT_CATALOG_ROLE`), and refuses tables
  with triggers or any incoming foreign key. Restore needs `CREATE SESSION`, `CREATE TABLE` and a tablespace quota in
  a database other than the source. Discovery shows tables in non-Oracle-maintained
  schemas that the login can see.
- **Tables:** an ordinary heap or index-organized table with one enabled,
  single-column `NUMBER` primary key holding integers within the signed 64-bit
  range (`NUMBER(p,0)`, `INTEGER` or plain `NUMBER`; each value is checked when it
  is read). Policy `--schema` is the owning schema in upper case as Oracle stores
  it (for example `SALES`); `--table` and `--time-column` likewise. The time column
  must be `DATE` or `TIMESTAMP`, with or without time zone; values without a zone
  are compared as UTC and `DATE` cutoffs round down to the second.
  `--equals-column` supports `CHAR`, `VARCHAR2`, `NCHAR` and `NVARCHAR2`.
- **Types:** `NUMBER`, `FLOAT`, `BINARY_FLOAT`, `BINARY_DOUBLE`, `DATE`,
  `TIMESTAMP` (with time zone and with local time zone), `CHAR`, `VARCHAR2`,
  `NCHAR`, `NVARCHAR2`, `CLOB`, `NCLOB`, `RAW` and `BLOB`. Tables with `LONG`,
  `XMLTYPE`, `JSON`, `INTERVAL`, `BOOLEAN`, `ROWID`, object or virtual columns are
  refused. Values are rendered to text by the server with fixed formats in a UTC
  session: numbers in exact decimal (scientific notation beyond 64 characters),
  binary floats exactly (`Inf`, `-Inf` and `Nan` included), dates and timestamps
  as ISO 8601 with a signed year, time zone regions with their daylight-saving
  abbreviation so the repeated hour stays exact, and `RAW`/`BLOB` as upper-case
  hex. Rows larger than 30,000 stored bytes are refused, never truncated.
- **Restore:** Oracle DDL commits on its own, so restore creates its journal
  first and the target table second, marking both with a table comment. A rerun
  adopts a target left unmarked by an interruption only when it is empty, newer
  than the journal and has exactly the archived columns. Every batch is read back
  and compared before it commits.
- **Outcomes and reclaim:** deletion records table (with LOB) and index segment
  sizes before and after (`archive outcomes`), which needs `SELECT` on
  `DBA_SEGMENTS`, `DBA_LOBS` and `DBA_INDEXES` (for example `SELECT_CATALOG_ROLE`).
  `archive reclaim` runs `ALTER TABLE ... SHRINK SPACE COMPACT CASCADE`, online
  while inserts and updates continue, then `SHRINK SPACE CASCADE`, which briefly
  locks the table to lower its high-water mark. It needs `ALTER` on the table,
  row movement enabled (coldctl never enables it: rowids change) and an ASSM
  tablespace; it returns space to the tablespace, never shrinking data files.
  If the window ends during compaction the result is
  `window_expired_inspect_required`: compacted rows are kept; check `V$SESSION`
  for a running `ALTER TABLE` before retrying.
- **Archives:** Oracle archives use manifest format 6. Standalone recovery and
  import accept it.
- **Analyze:** sizes come from `DBA_SEGMENTS` when the login can read it, otherwise
  from optimizer statistics; age estimates come from existing column histograms
  (frequency, top-frequency, height-balanced and hybrid). No rows are scanned.

Integration tests need disposable source and restore pluggable databases; see the
`oracle` job in `.github/workflows/ci.yml` and `scripts/oracle_test_bootstrap.sh`.

## Archive Gateway manifest signing

For trusted Archive Gateway discovery, set both `COLDCTL_ARCHIVE_BINDING` and
`COLDCTL_ARCHIVE_SIGNING_SEED` in the archiving worker's environment. The seed is
a standard-base64 32-byte Ed25519 secret; enroll its public key and a unique
storage-namespace binding with the Gateway administrator. Newly completed
manifests include a signature over their contents and export-start time. Keep
the same signing configuration during job recovery. With neither variable set,
legacy unsigned manifests remain unchanged; partial or invalid configuration
fails manifest publication. Signed manifests are limited to 8 MiB. See the
Gateway README for enrollment, key rotation, OIDC and grant configuration.

## Other agent features

- `coldctl agent monitor`: local metrics, durable failures and optional alert hooks.
- `coldctl agent sync --watch`: opt-in background upload of allowlisted lifecycle
  metadata to a coldctl Cloud workspace. Database contents and archive files stay
  local; Cloud cannot execute agent commands.
- `coldctl protection`: source-scoped operating windows, monitored lag/load
  admission and adaptive delays.
- Read-only source/archive/Gateway comparisons: [SHADOW_VALIDATION.md](SHADOW_VALIDATION.md).
