# Changelog

User-facing changes in each release. The release workflow copies the matching
section into the GitHub release notes.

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
