# coldctl

**Keep your database lean.**

Move old rows out of Postgres into Parquet in your own bucket — verified row by
row before anything is deleted.

Most apps only read the last few weeks of data, but every row ever written stays
in the primary database. Tables grow, RDS and Cloud SQL storage bills climb, and
backups, restores and vacuum get slower every month. coldctl finds the old rows,
copies them to Parquet in storage you own, checks the copy, and only then (if
you ask) deletes them from the source.

## See it work

Docker is the only prerequisite. From a checkout of this repository:

```sh
scripts/demo.sh
```

This starts Postgres with two years of synthetic shop orders and a local
S3-compatible bucket. It runs `coldctl analyze`, archives completed orders older
than 30 days to Parquet, verifies every file, and queries the archive with
DuckDB straight from the bucket. In a real run, 132,450 orders went into 133
Parquet files in 12 seconds and were verified in under 2 seconds. Nothing is
deleted unless you run `scripts/demo.sh --delete`; with it, the `orders` table
went from 150,000 rows (26 MB) to 17,550 rows (3.2 MB). The demo uses the
published coldctl release, so nothing is compiled: it takes about a minute, plus
a one-time image download or build. Details and cleanup:
[examples/quickstart](examples/quickstart/README.md).

## Try it on your database (read-only)

### 1. Install

Linux x86_64 (glibc 2.39 or newer, e.g. Ubuntu 24.04):

```sh
curl -fsSL https://raw.githubusercontent.com/coldctl/coldctl/main/scripts/install.sh -o install.sh
sh install.sh
```

The script checks SHA-256 checksums, installs `coldctl` to `~/.local/bin`, and
prints the commands to install the signed PostgreSQL connector. It does not
touch any database. Windows x64 builds are on
[GitHub Releases](https://github.com/coldctl/coldctl/releases). On other
platforms, use [Docker](DOCKER.md) or the quickstart image. To build from source
(Rust 1.89), see [CONTRIBUTING.md](CONTRIBUTING.md).

### 2. Connect and analyze

```sh
coldctl init
export PG_PASSWORD='...'   # a read-only role is enough
coldctl source add postgres --name app \
  --url 'postgres://reader@db.example.com:5432/app?sslmode=require' \
  --password-env PG_PASSWORD
coldctl source test app
coldctl analyze app --older-than 90d
```

Only the name of the password variable is saved, never the password. TLS is
required by default. `analyze` reads catalog sizes and the planner statistics
Postgres already keeps. It does not scan or change table rows. Output looks like
this (numbers are illustrative):

```text
Summary: rows older than 90 days (before 2025-09-09 UTC)
  Candidate tables      2 of 4 (primary key + date/timestamp column)
  Candidate size        50.0 GiB     measured (table + TOAST + indexes)
  Older than cutoff     31.0 GiB     estimate, from planner statistics; unknown for 1 table
  Cost of old data      $3.56/month  estimate, at $0.115 per GB-month, assumed; set --storage-price

Top candidates (size measured; older share, data and cost are estimates)
  TABLE                 COLUMN            SIZE    OLDER  OLD DATA      COST
  public.events         created_at    40.0 GiB     ~78%  ~31.0 GiB     ~$3.56/mo
  public.order_history  created_at    10.0 GiB  unknown  unknown       no planner statistics

Next step: preview an archive of public.events by created_at (no table rows are read or written):
  coldctl destination add local --name archive --path ./coldctl-archive
  coldctl policy create --name events-archive --source app --destination archive --schema public --table events --time-column created_at --older-than-days 90
  coldctl archive plan events-archive
```

When statistics are missing, it says "unknown" instead of guessing. Pass
`--storage-price` with your own per-GB-month price, or `--output json` for
scripts. Managed Postgres with a private CA: see `--tls-ca-env` in
[CONNECTORS.md](CONNECTORS.md).

## Archive, verify, then delete (opt-in)

```sh
# Where archives go: a local directory, or your own S3, Azure Blob or GCS bucket
coldctl destination add local --name archive --path ./coldctl-archive
coldctl destination test archive

# What to archive: events older than 90 days
coldctl policy create --name old-events --source app --destination archive \
  --schema public --table events --time-column created_at --older-than-days 90

coldctl archive plan old-events      # dry run: validates and estimates, reads no table rows
coldctl archive run old-events --source-stability immutable-rows
coldctl archive verify <job-id>      # re-reads every file and checks it against the manifest

# Optional, and only after verify passes
coldctl archive delete <job-id> --confirm-delete --confirm-original-source
```

`archive run` never deletes. `--source-stability immutable-rows` is your
statement that the selected rows no longer change. Add
`--equals-column status --equals-value completed` to a policy to archive only
finished rows. `archive delete` deletes in small batches and compares each
deleted row with the archive; any mismatch rolls back the batch. Deleting rows
frees space for reuse inside the database; returning it to the disk needs
`pg_repack`, `VACUUM FULL` or a storage resize. How locking works:
[DELETION.md](DELETION.md).

The archive is plain Parquet plus a manifest, one directory per job. Query it
with any Parquet tool, for example DuckDB:

```sql
SELECT count(*) FROM read_parquet('coldctl-archive/<job-id>/*.parquet');
```

Numeric, date and timestamp values are stored as exact text, so cast them in
queries (`CAST(total AS DECIMAL(14,2))`). `coldctl archive restore` loads an
archive back into a new table in the same database engine.

## Why coldctl

- **Verified before deleted.** Every row is compared with the archive before the
  delete commits. Mismatches roll back. Deletion is opt-in and off by default.
- **Your bucket, open Parquet.** Archives go to storage you own. Query them with
  DuckDB or anything else that reads Parquet. No lock-in, and your data never
  leaves your infrastructure.
- **Start read-only.** `coldctl analyze` shows what you could reclaim without
  touching data.

How it compares with what teams usually do:

- **Partitioning and `DROP PARTITION`.** Fast and cheap when the table was
  partitioned by time from the start. Retrofitting it to a large live table is a
  project, and dropped data is gone unless you export it first. coldctl works on
  ordinary tables with a primary key and a timestamp column.
- **`pt-archiver` and cron scripts.** Familiar and free. You build and maintain
  the export format, the check that the copy is complete, resume after failure,
  and the audit trail yourself. coldctl does those as part of each job.
- **MongoDB Atlas Online Archive.** Built into Atlas and easy to turn on. It is
  specific to Atlas, and the data stays in Atlas-managed storage. coldctl writes
  open Parquet to your own bucket and also covers PostgreSQL and MySQL.

## What works today

- **Databases:** PostgreSQL; MySQL 8.4 (InnoDB); MongoDB 8.0 replica sets (raw
  BSON archives); SQL Server 2019/2022 and Azure SQL, with SQL,
  Microsoft Entra ID or Windows sign-in; Oracle Database 19c, 21c and 23ai.
  Each engine is a separate signed connector. See
  [CONNECTORS.md](CONNECTORS.md).
- **Destinations:** local directory, Amazon S3 and S3-compatible storage, Azure
  Blob Storage, Google Cloud Storage. See [SINKS.md](SINKS.md).
- **Operations:** resumable batched jobs, offline verification, restore to a new
  table, parent-child table groups, a long-running scheduler
  ([SCHEDULER.md](SCHEDULER.md)), and local state backups.
- **Platforms:** prebuilt binaries for Linux x86_64 (glibc 2.39+) and Windows x64.
  Docker on Linux x86_64 ([DOCKER.md](DOCKER.md)).

Limits worth knowing:

- Archiving tables that are still being updated is in acceptance testing. Today,
  archive rows that no longer change, such as events, logs and completed orders.
- Deletion is opt-in and off by default.
- There is no prebuilt macOS or ARM binary. Use the Docker quickstart to evaluate
  on those machines.
- A built-in SQL/BI endpoint for archives is not supported. Archive retention,
  legal holds and S3 Object Lock work on S3 and local destinations
  ([RETENTION.md](RETENTION.md)), not yet on Azure or GCS. Archive Gateway serves SQL
  Server and Oracle archives only from releases with manifest format 5 and 6
  support. Archive Gateway serves SQL Server archives only from
  a release with manifest format 5 support.

## Learn more

- [Quickstart](examples/quickstart/README.md): the one-command demo
- [Connectors and integrations](CONNECTORS.md): PostgreSQL TLS/CA setup, MySQL, MongoDB, SQL Server, Oracle
- [Verified source deletion](DELETION.md): locking, foreign keys, table groups
- [Destinations](SINKS.md): S3, Azure Blob, GCS and local storage
- [Scheduler](SCHEDULER.md): recurring archive and deletion
- [Retention and legal hold](RETENTION.md): retention periods, holds, disposal, S3 Object Lock
- [Shadow validation](SHADOW_VALIDATION.md): read-only source/archive comparisons
- [Docker deployment](DOCKER.md)
- [Online documentation](https://www.coldctl.com/docs)

**Archive Gateway.** A separate, self-hosted web UI that searches your Parquet
archives with DuckDB, without loading them back into the database. It is
developed as a separate project.

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) to
build and test, and [RELEASING.md](RELEASING.md) for packaging, signing and the
release procedure.

## License

[Apache-2.0](LICENSE)
