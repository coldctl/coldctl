# coldctl quickstart

See coldctl work end to end on your laptop in a few minutes, with one command and
nothing to install except Docker.

The demo starts a Postgres database holding two years of synthetic shop orders
and a local S3-compatible bucket. It then:

1. connects coldctl to Postgres and runs `coldctl analyze` (read-only),
2. adds the bucket and creates a policy for **completed orders older than 30 days**,
3. does a dry run with `coldctl archive plan`,
4. archives those orders to Parquet in the bucket and verifies every file,
5. lists the Parquet files and queries them with DuckDB, straight from the bucket.

Postgres rows are **not deleted** unless you ask for it with `--delete`.

## Prerequisites

- Docker with Compose v2 (`docker compose version`). Docker Desktop works on
  macOS, Windows (WSL 2) and Linux.
- About 1 GB of free disk for the images (about 5 GB more with `--from-source`).

## Run it

From the repository root:

```sh
scripts/demo.sh
```

or from this directory:

```sh
./demo.sh
```

The demo runs the coldctl release that matches this checkout's version. It
pulls the published `ghcr.io/coldctl/coldctl-quickstart` image, or, if that is
not available, builds it locally from the release's signed assets: the agent
archive is checked against the release checksums and the PostgreSQL connector is
installed through the signed registry, as in a real install. Nothing is
compiled. On a laptop the whole demo, deletion included, took under a minute
with the image in place; building the image adds about two minutes once.

To try this checkout's unreleased code instead, compile it into the image:

```sh
./demo.sh --from-source
```

That takes several minutes the first time (about 7 on a laptop). If the
checkout's version has not been released yet, the demo builds from source
automatically.

Every run starts from a fresh database and an empty bucket.

The bucket is the [moto](https://github.com/getmoto/moto) S3 emulator, pinned to
the same image coldctl's CI tests against. It keeps objects in memory, so the
archive disappears when the demo stops.

To also see verified deletion:

```sh
./demo.sh --delete
```

## What you will see

Each step prints a numbered banner, the exact command, and its output. These
excerpts are from a real run; job IDs, dates and timings will differ.

The database starts like this:

```text
   table   |  rows   | size_on_disk
-----------+---------+--------------
 customers | 20,000  | 4112 kB
 events    | 300,000 | 88 MB
 orders    | 150,000 | 26 MB
```

`coldctl analyze` measures table sizes and estimates how much is older than the
cutoff from Postgres's own statistics, without reading rows:

```text
[4/11] Analyze: what could you move out? (read-only)
$ coldctl analyze shop
Summary: rows older than 30 days (before 2026-11-08 UTC)
  Candidate tables      3 of 3 (primary key + date/timestamp column)
  Candidate size        118.8 MiB    measured (table + TOAST + indexes)
  Older than cutoff     109.7 MiB    estimate, from planner statistics
  Cost of old data      $0.01/month  estimate, at $0.115 per GB-month, assumed; set --storage-price

Top candidates (size measured; older share, data and cost are estimates)
  TABLE           COLUMN             SIZE    OLDER  OLD DATA      COST
  shop.events     occurred_at    88.4 MiB     ~92%  ~81.4 MiB     ~$0.01/mo
  shop.orders     created_at     26.4 MiB     ~92%  ~24.2 MiB     ~$0.00/mo
  shop.customers  created_at      4.0 MiB    ~100%  ~4.0 MiB      ~$0.00/mo
```

The demo database is small, so the cost is cents. On a production database the
same report runs in seconds and the numbers are in gigabytes.

Archiving and verifying the completed orders:

```text
[8/11] Archive to Parquet
$ coldctl archive run old-orders --source-stability immutable-rows
✓ Archive job 9f7b8d6a-03c4-40ef-8f21-33d67dfe27d0: Completed.
Rows: 132450 | Parquet files: 133 | Bytes: 8848179
Archive: s3://coldctl-archive/quickstart/9f7b8d6a-03c4-40ef-8f21-33d67dfe27d0
Source rows were not deleted.

[9/11] Verify the archive
$ coldctl archive verify 9f7b8d6a-03c4-40ef-8f21-33d67dfe27d0
✓ Verified 9f7b8d6a-03c4-40ef-8f21-33d67dfe27d0: 132450 rows in 133 files in 1.810 seconds.
```

The archive took 12 seconds. The demo then queries the Parquet files in place
with DuckDB: total count and revenue, orders per month, and one customer's
order history.

With `--delete`, every archived row is compared with the archive before it is
removed, and the table shrinks:

```text
[12/12] Delete the archived rows from Postgres (opt-in)
$ coldctl archive delete <job-id> --confirm-delete --confirm-original-source
✓ Deletion complete for job <job-id>.
Rows checked: 132450 | Deleted: 132450 | Left in source (changed since archive): 0 | Already absent: 0
Every archive file was re-verified before any row was deleted.

The demo database now:
   table   |  rows   | size_on_disk
-----------+---------+--------------
 orders    | 17,550  | 3224 kB
```

## What the demo does not hide

- **Source stability.** `--source-stability immutable-rows` is your statement that
  the selected rows no longer change. Completed orders fit. Archiving tables that
  are still being updated is in acceptance testing; today, archive rows that no
  longer change, such as events, logs and completed orders.
- **Plain HTTP and no TLS.** The bucket is reached at `http://127.0.0.1:9000` and
  Postgres with `sslmode=disable` because both are local containers. coldctl only
  allows plain HTTP to loopback emulators and requires TLS to Postgres by default.
- **Text columns in Parquet.** `numeric`, `date` and timestamp values are stored as
  exact text so nothing is lost to rounding. Cast them in queries, for example
  `CAST(total AS DECIMAL(14,2))`.
- **Reclaiming disk.** After `--delete`, Postgres reuses the freed space for new
  rows. To return it to the operating system the demo runs plain Postgres
  `VACUUM FULL`, which locks the table. On a production database, use `pg_repack`
  or a maintenance window.
- **Not a deployment image.** The quickstart image bundles DuckDB and sleeps
  until the demo calls it. For production, see [DOCKER.md](../../DOCKER.md). With
  `--from-source`, the image also enables coldctl's development connector path to
  run a connector built from this checkout; release builds only run signed
  connector packages.

## Look around

While the containers are running:

```sh
# coldctl inside the demo container (state lives in a Docker volume)
docker compose -f examples/quickstart/compose.yaml exec coldctl coldctl jobs list
docker compose -f examples/quickstart/compose.yaml exec coldctl coldctl jobs show <job-id>

# Postgres
docker compose -f examples/quickstart/compose.yaml exec postgres psql -U shop -d shop

# DuckDB against the bucket
docker compose -f examples/quickstart/compose.yaml exec coldctl duckdb
```

The demo stores DuckDB's S3 settings, so you can query right away. If you
start DuckDB some other way, connect to the bucket first:

```sql
CREATE SECRET (TYPE s3, KEY_ID 'quickstart', SECRET 'quickstart-secret',
  REGION 'us-east-1', ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false);
SELECT count(*) FROM read_parquet('s3://coldctl-archive/quickstart/*/*.parquet');
```

## Clean up

```sh
./demo.sh down          # or: scripts/demo.sh down
```

This removes the demo containers and their volumes (database, bucket and coldctl
state). The image stays so the next run is fast; list and remove it with
`docker image ls '*coldctl-quickstart*'` and `docker image rm`.

## Next: point it at your own database

Start read-only. `coldctl analyze` reads catalog metadata and planner statistics
and does not scan or change table rows. You can run it from the quickstart image
against any Postgres your machine can reach:

```sh
export PG_PASSWORD='...'      # a read-only role is enough for analyze
docker volume create coldctl-trial
run() { docker run --rm -e PG_PASSWORD -v coldctl-trial:/var/lib/coldctl ghcr.io/coldctl/coldctl-quickstart:latest coldctl "$@"; }

run init
run source add postgres --name mydb \
  --url 'postgres://reader@db.example.com:5432/app?sslmode=require' --password-env PG_PASSWORD
run source test mydb
run analyze mydb
```

For a database on your own machine, use `host.docker.internal` as the host
(Docker Desktop) or add `--network host` to `docker run` on Linux. For a managed
Postgres with a private CA, see the `--tls-ca-env` option in
[CONNECTORS.md](../../CONNECTORS.md#postgresql).

When you are ready to archive, add your own bucket with `coldctl destination add
s3|azure|gcs` (see [SINKS.md](../../SINKS.md)), create a policy, and run
`coldctl archive plan` before `coldctl archive run`. Deletion is opt-in and off by
default; `coldctl archive delete` removes only rows that match the verified archive.

## Files

| File | Purpose |
| --- | --- |
| `compose.yaml` | Postgres, the S3 emulator, bucket creation and the coldctl container |
| `seed.sql` | Synthetic `shop` schema: customers, orders and events over two years |
| `Dockerfile` | Quickstart image from a published release: coldctl, the signed Postgres connector and the DuckDB CLI |
| `Dockerfile.source` | The same image compiled from this checkout (`--from-source`) |
| `demo.sh` | The numbered walkthrough; `--delete`, `--from-source` and `down` options |
