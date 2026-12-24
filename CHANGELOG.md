# Changelog

User-facing changes in each release. The release workflow copies the matching
section into the GitHub release notes.

## Unreleased

### New

- **Archive retention and legal hold** (S3 and local destinations).
  - `coldctl policy create --keep-archive-days N` keeps each archive until its
    cutoff plus N days.
  - `coldctl retention status` shows every job's date and state.
  - `coldctl retention hold create|release|list` manages legal holds that
    block disposal. Holds are kept as history and never deleted.
  - `coldctl retention dispose --confirm` removes expired, verified, unheld
    archives by their exact recorded versions. It then writes a disposal
    record to `disposals/<job>.json`, signed when manifest signing is
    configured.
  - `coldctl destination add s3 --object-lock compliance|governance` writes
    every archive object under S3 Object Lock until its retain-until date, and
    mirrors legal holds onto the objects.
  - Without these options nothing changes: archives are kept forever and never
    deleted. See [RETENTION.md](RETENTION.md).
- The state schema moves to version 23. Run `coldctl init` after upgrading.

### Fixed

- **Oracle restore no longer gets stuck after a failed first attempt.** If the
  first restore failed right after creating its journal table, for example
  because the login had no tablespace quota, every retry was refused until the
  journal and target were dropped by hand. A retry now writes the missing
  journal row and continues, provided the target is still empty. Missing or
  exceeded tablespace quota (ORA-01950, ORA-01536) is reported as a permission
  error instead of a generic configuration error.

## v0.1.6

### New

- **Oracle sources.** `coldctl source add oracle` and the separate signed
  `coldctl-connector-oracle` support Oracle Database 19c, 21c and 23ai
  (qualified on 21c and 23ai) with the same features as PostgreSQL and SQL
  Server: test, discovery with foreign keys, analysis from existing optimizer
  statistics, archive with resume and verification, read-back-verified restore
  into a separate database, verified deletion, parent-child table groups, live
  values, recurring archives, and measured outcomes with online `SHRINK SPACE`
  reclaim. Connections use TCPS verified against the operating system trust
  store by default. The package includes Oracle Instant Client Basic Light,
  unmodified and with Oracle's license, so nothing else is installed from
  Oracle; Linux needs the system `libaio` package. Archives use manifest
  format 6, which Archive Gateway serves.
- **Oracle deletion rules.** Each batch locks its archived keys with a bounded
  `FOR UPDATE WAIT` and deletes only rows that match the verified archive.
  Triggers and incoming foreign keys are checked through `DBA_TRIGGERS` and
  `DBA_CONSTRAINTS` (for example `SELECT_CATALOG_ROLE`). A group parent with
  incoming keys is deleted only when every key is `ON DELETE NO ACTION`; child
  selection needs the `CREATE TABLE` privilege for session-private temporary
  tables. See DELETION.md.

### Changed

- State schema 22 admits Oracle sources; run `coldctl init` after upgrading.
  Monitoring accepts schema 22.

## v0.1.5

### New

- **SQL Server sources.** `coldctl source add sqlserver` and the separate signed
  `coldctl-connector-sqlserver` support SQL Server 2019 and 2022 and Azure SQL
  over verified TLS: test, discovery with foreign keys, analysis, bounded
  archive export with resume and verification, and read-back-verified restore
  into a separate database. Archives use manifest format 5, which Archive
  Gateway serves.
- **SQL Server sign-in.** `source add sqlserver --auth` adds Microsoft Entra ID
  (service principal, managed identity, workload identity, Azure CLI, or an
  access token from an environment variable) and, in the Windows connector,
  Windows integrated and `DOMAIN\user` sign-in. Tokens are requested by coldctl
  just before connecting and never stored.
- **SQL Server table groups and recurring archives.** `archive group-run` with
  `--select-children`, `group-delete`, recurring archives and recurring groups
  work for SQL Server. Parent deletion locks parent keys exclusively and refuses
  while any child row still references them, including through `CASCADE`.
- **SQL Server live values and reclaim.** `--source-stability live-values`
  defers changed rows at deletion instead of failing the batch. Deletion records
  table and index sizes before and after, and `archive reclaim` compacts indexes
  online with `REORGANIZE` within the given window.
- **SQL Server verified deletion.** `archive delete` works for SQL Server
  archives: key-locked batches compared against the archive, refusing tables
  with triggers, and tables with incoming foreign keys outside a group. It needs
  `VIEW DEFINITION` on the database. See [DELETION.md](DELETION.md#sql-server)
  and [CONNECTORS.md](CONNECTORS.md#sql-server).

### Changed

- State schema 21 admits SQL Server sources; run `coldctl init` after upgrading.
  Monitoring accepts schemas 17 through 21.
- `source test` labels the server version with its engine instead of always
  printing "PostgreSQL".
- `analyze` uses each engine's own terms (for example `DBCC SHRINKFILE` and
  "statistics histograms" for SQL Server) instead of PostgreSQL's TOAST,
  `VACUUM FULL` and BRIN wording, and estimates the older share for SQL Server
  from existing statistics histograms.
- Clearer connector failures: TLS handshake and certificate errors, connection
  failures and a target restore table owned by another archive job each get a
  specific message. Azure SQL transient errors (including a serverless database
  resuming from auto-pause) are retryable connectivity failures instead of
  configuration errors. A restore target busy with another restore is reported
  as busy and retryable.
- `coldctl --help` names all supported engines.

## v0.1.4

### New

- **The quickstart demo runs the published release.** `scripts/demo.sh` now
  pulls `ghcr.io/coldctl/coldctl-quickstart:<version>`, or builds that image
  from the release's signed assets: the agent archive is checked against
  `SHA256SUMS` and the PostgreSQL connector is installed through the signed
  registry. Nothing is compiled, and the full demo takes about a minute instead
  of about six. `--from-source` still compiles the checkout.
- **Readable `archive delete` and `archive deletion-status`.** A short summary
  (rows checked, deleted, left in source, already absent, how the archive was
  verified) replaces the raw JSON. `--output json` prints the previous report
  unchanged.
- **`archive plan` groups its warnings** into "Review before running" (specific
  to this table) and "Notes" (standing caveats). Warnings the CLI does not
  recognise stay under Review.
- When no index leads with the time column, `archive plan` suggests a
  copy-paste `CREATE INDEX CONCURRENTLY` statement.

### Changed

- `archive run` repeats only the warnings that need review, plus a pointer to
  the notes, instead of every caveat again. The preflight line shows free space
  in GiB and the `--source-stability` value as typed.
- `archive plan` no longer warns about a sequential scan when most of the table
  qualifies; it notes that the scan is expected.
- The quickstart uses the moto S3 emulator (MinIO images are no longer
  published) and keeps its full log when output is redirected.
- CLI messages use the product name "coldctl".

### Platforms

- Agents now ignore signed-catalog entries for platforms they do not recognise,
  instead of rejecting the whole catalog, and recognise `aarch64-apple-darwin`.
  This lets a later release add macOS connector packages without breaking 0.1.4
  agents. macOS packages are not published in this release; see `RELEASING.md`.

### Upgrading

Stop workers and back up state (`coldctl state backup --to <file>`) before
upgrading, then upgrade the agent and every installed connector to 0.1.4
together. Rolling back needs the matching state backup.

## v0.1.3

### New

- **`coldctl analyze` shows what you could reclaim.** A summary now opens the
  report: measured table sizes, plus an estimate of data older than a cutoff
  and its monthly storage cost. Set the cutoff with `--older-than` (default
  `30d`) and the price with `--storage-price` (default 0.115 USD per GB-month,
  shown as assumed). Estimates come from PostgreSQL statistics (`pg_stats`);
  no rows are scanned. Values that can't be estimated show as `unknown`. The
  report ends with the command for the next step. New JSON fields are
  additive. Update the PostgreSQL connector together with the agent to get the
  age estimate.
- **One-command demo.** `scripts/demo.sh` starts PostgreSQL with sample data,
  a local S3-compatible bucket and coldctl, then runs analyze, archive and
  verify, and queries the Parquet files with DuckDB. Nothing is deleted unless
  you pass `--delete`. See `examples/quickstart`.
- **`scripts/install.sh`** installs the latest Linux release to `~/.local/bin`
  after checking SHA-256 checksums.
- **Google Cloud Storage** archive destination, including recurring archives.
- **Docker deployment** with Compose, resource limits and upgrade steps
  (`DOCKER.md`).
- **Measured outcomes.** Archive and deletion runs record what was moved and
  deleted, and PostgreSQL space reclamation runs in bounded steps.
- **Signed archive manifests** let the Archive Gateway discover new archives
  automatically and refuse unsigned or misplaced ones.
- **Coordinated PostgreSQL and MySQL archiving** with recurring shadow
  validation; recurring cycles for MySQL and Azure Blob.
- PostgreSQL deletion of rows from tables that are still being written, using
  value-equivalent checks, with crash recovery. This is in acceptance testing:
  for production, archive rows that no longer change.
- `archive verify` reports elapsed time.

### Changed

- Verification, restore and deletion read exactly the object version recorded
  at archive time (S3 version ID, Azure blob version, GCS generation). An
  overwrite at the same key is never used. On versioned S3 buckets, grant
  `s3:GetObjectVersion`. Deletion no longer re-downloads the whole archive on
  every run.
- PostgreSQL and MySQL deletion holds narrower locks.
- Managed PostgreSQL services with a private CA are supported through
  `--tls-ca-env`.
- The README is rewritten around a first run. Deletion internals, connector
  details and the release procedure moved to `DELETION.md`, `CONNECTORS.md` and
  `RELEASING.md`.

### Security

- Release builds refuse unverified connector executables.
  `COLDCTL_ALLOW_UNVERIFIED_CONNECTOR` now works only in debug builds.
- Dependency updates clear current RustSec advisories, including a Tokio
  advisory.

### Upgrading

Stop workers and back up state (`coldctl state backup --to <file>`) before upgrading, then
upgrade the agent and every installed connector to 0.1.3 together. Rolling back
needs the matching state backup.
