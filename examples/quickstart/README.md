# coldctl quickstart

See coldctl work end to end on your laptop in a few minutes, with one command and
nothing to install except Docker.

The demo starts a Postgres database holding two years of synthetic shop orders
and a local S3-compatible bucket (MinIO). It then:

1. connects coldctl to Postgres and runs `coldctl analyze` (read-only),
2. adds the bucket and creates a policy for **completed orders older than 30 days**,
3. does a dry run with `coldctl archive plan`,
4. archives those orders to Parquet in the bucket and verifies every file,
5. lists the Parquet files and queries them with DuckDB, straight from the bucket.

Postgres rows are **not deleted** unless you ask for it with `--delete`.

## Prerequisites

- Docker with Compose v2 (`docker compose version`). Docker Desktop works on
  macOS, Windows (WSL 2) and Linux.
- About 5 GB of free disk for the Rust build cache and images.
- Port 9001 free on localhost for the optional MinIO console. Use
  `QUICKSTART_MINIO_CONSOLE_PORT=9101 ./demo.sh` to pick another one.

## Run it

From the repository root:

```sh
scripts/demo.sh
```

or from this directory:

```sh
./demo.sh
```

The first run compiles coldctl from this checkout inside Docker, which takes
several minutes once. Later runs reuse the image and skip the build. Every run
starts from a fresh database.

To also see verified deletion:

```sh
./demo.sh --delete
```

## What you will see

Each step prints a numbered banner, the exact command, and its output. The
configuration steps look like this:

```text
[2/11] Add the Postgres source
Only the name of the password variable is saved, never the password.
$ coldctl source add postgres --name shop --url 'postgres://shop@postgres:5432/shop?sslmode=disable' --password-env PGPASSWORD
✓ Source 'shop' configured. Run `coldctl source test shop` to check access.

[5/11] Add the archive bucket (MinIO, S3-compatible)
Archives go to storage you own. Here it is a local MinIO bucket.
$ coldctl destination add s3 --name minio --bucket coldctl-archive --region us-east-1 --prefix quickstart --endpoint http://127.0.0.1:9000 --allow-http
✓ S3 destination 'minio' configured. Run destination test to check access.

[6/11] Create a policy: completed orders older than 30 days
Policies are saved locally. Deletion is opt-in and off by default.
$ coldctl policy create --name old-orders --source shop --destination minio --schema shop --table orders --time-column created_at --older-than-days 30 --equals-column status --equals-value completed --batch-size 1000
✓ Policy 'old-orders' saved. Run `coldctl policy validate old-orders`.
```

The archive and verify steps end with a summary in this form (your job ID and
numbers will differ):

```text
[8/11] Archive to Parquet
$ coldctl archive run old-orders --source-stability immutable-rows
✓ Archive job <job-id>: Completed.
Rows: <rows> | Parquet files: <files> | Bytes: <bytes>
Archive: s3://coldctl-archive/quickstart/<job-id>
Source rows were not deleted.

[9/11] Verify the archive
$ coldctl archive verify <job-id>
✓ Verified <job-id>: <rows> rows in <files> files in <seconds> seconds.
```

The seed data has 150,000 orders, so expect roughly 130,000 archived orders in
about 130 Parquet files (one file per 1,000-row batch). The demo then queries
them in place with DuckDB: total count and revenue, orders per month, and one
customer's order history.

> These excerpts come from running the configuration commands directly. The full
> Docker run has not yet been captured for this README; replace the placeholder
> blocks with real output after the first end-to-end run.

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
- **Development connector.** The quickstart image builds the Postgres connector
  from this checkout and enables coldctl's development connector path. Release
  builds only run signed connector packages. Use this image for evaluation, not
  for production.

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

In DuckDB, connect to the bucket first:

```sql
CREATE SECRET (TYPE s3, KEY_ID 'quickstart', SECRET 'quickstart-secret',
  REGION 'us-east-1', ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false);
SELECT count(*) FROM read_parquet('s3://coldctl-archive/quickstart/*/*.parquet');
```

The MinIO console is at <http://localhost:9001> (user `quickstart`, password
`quickstart-secret`).

## Clean up

```sh
./demo.sh down          # or: scripts/demo.sh down
```

This removes the demo containers and their volumes (database, bucket and coldctl
state). The built image stays so the next run is fast; remove it with
`docker image rm coldctl-quickstart:local`.

## Next: point it at your own database

Start read-only. `coldctl analyze` reads catalog metadata and planner statistics
and does not scan or change table rows. You can run it from the quickstart image
against any Postgres your machine can reach:

```sh
export PG_PASSWORD='...'      # a read-only role is enough for analyze
docker volume create coldctl-trial
run() { docker run --rm -e PG_PASSWORD -v coldctl-trial:/var/lib/coldctl coldctl-quickstart:local coldctl "$@"; }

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
| `compose.yaml` | Postgres, MinIO, bucket creation and the coldctl container |
| `seed.sql` | Synthetic `shop` schema: customers, orders and events over two years |
| `Dockerfile` | Quickstart image: coldctl, the Postgres connector and the DuckDB CLI |
| `demo.sh` | The numbered walkthrough; `--delete` and `down` options |
