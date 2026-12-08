#!/usr/bin/env bash
# coldctl quickstart: archive two years of old orders from Postgres to Parquet in
# a local S3-compatible bucket, verify them, and query them with DuckDB.
#
#   ./demo.sh                run the demo; Postgres rows are never deleted
#   ./demo.sh --delete       same, then delete the archived rows after a
#                            row-by-row check against the archive (opt-in)
#   ./demo.sh --from-source  run this checkout's code instead of the release
#   ./demo.sh down           remove the demo containers and volumes
#
# Requires Docker with Compose v2. Each run starts from a fresh database.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE=(docker compose -f "$HERE/compose.yaml")
BUCKET=coldctl-archive
PREFIX=quickstart

usage() {
    sed -n '2,10p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

DELETE=0
FROM_SOURCE=0
for arg in "$@"; do
    case "$arg" in
        run) ;;
        --delete) DELETE=1 ;;
        --from-source) FROM_SOURCE=1 ;;
        down | clean)
            "${COMPOSE[@]}" down --volumes --remove-orphans
            exit 0
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        *)
            usage >&2
            exit 2
            ;;
    esac
done

if [ -t 1 ]; then
    BOLD=$'\033[1m' DIM=$'\033[2m' GREEN=$'\033[32m' RESET=$'\033[0m'
else
    BOLD="" DIM="" GREEN="" RESET=""
fi

TOTAL=11
[ "$DELETE" = 1 ] && TOTAL=12
STEP=0

step() {
    STEP=$((STEP + 1))
    printf '\n%s[%d/%d] %s%s\n' "$BOLD" "$STEP" "$TOTAL" "$1" "$RESET"
    if [ -n "${2:-}" ]; then printf '%s\n' "$2"; fi
}

die() {
    printf 'error: %s\n' "$*" >&2
    exit 1
}

# Print a command the way you would type it, quoting only where needed.
show_command() {
    local out="" arg
    for arg in "$@"; do
        if [[ "$arg" =~ ^[A-Za-z0-9_./:=@,+-]+$ ]]; then
            out+=" $arg"
        else
            out+=" '${arg//\'/\'\\\'\'}'"
        fi
    done
    printf '%s$%s%s\n' "$DIM" "$out" "$RESET"
}

# coldctl runs inside the quickstart container, which keeps its state in a volume.
coldctl() {
    show_command coldctl "$@"
    "${COMPOSE[@]}" exec -T coldctl coldctl "$@"
}

psql_shop() {
    "${COMPOSE[@]}" exec -T postgres psql -U shop -d shop -X -q -P pager=off -c "$1"
}

# Store DuckDB's S3 settings once (quietly) so each query below prints only its result.
duckdb_setup() {
    "${COMPOSE[@]}" exec -T coldctl duckdb -c "CREATE OR REPLACE PERSISTENT SECRET quickstart (TYPE s3,
      KEY_ID 'quickstart', SECRET 'quickstart-secret', REGION 'us-east-1',
      ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false);" >/dev/null
}

duckdb_query() {
    printf '%sduckdb> %s%s\n' "$DIM" "$1" "$RESET"
    "${COMPOSE[@]}" exec -T coldctl duckdb -c "LOAD httpfs; $1"
}

table_sizes() {
    psql_shop "SELECT t AS \"table\", to_char(n, 'FM999,999,999') AS rows,
                      pg_size_pretty(pg_total_relation_size(('shop.' || t)::regclass)) AS size_on_disk
               FROM (SELECT 'customers' AS t, count(*) AS n FROM shop.customers
                     UNION ALL SELECT 'events', count(*) FROM shop.events
                     UNION ALL SELECT 'orders', count(*) FROM shop.orders) counts
               ORDER BY t;"
}

command -v docker >/dev/null 2>&1 || die "Docker is required: https://docs.docker.com/get-docker/"
command -v curl >/dev/null 2>&1 || die "curl is required."
docker compose version >/dev/null 2>&1 || die "Docker Compose v2 is required ('docker compose')."
docker info >/dev/null 2>&1 || die "Docker is installed but not running."

printf '%scoldctl quickstart%s\n' "$BOLD" "$RESET"
printf 'Keep your database lean: move old rows out of Postgres into Parquet in your own bucket.\n'

REPO_ROOT="$(cd "$HERE/../.." && pwd)"
VERSION="$(sed -n 's/^version = "\([^"]*\)"$/\1/p' "$REPO_ROOT/Cargo.toml" | head -n 1)"
[ -n "$VERSION" ] || die "could not read the coldctl version from Cargo.toml"

build_from_source() {
    QUICKSTART_IMAGE=coldctl-quickstart:source
    printf 'Building coldctl %s from this checkout. The first build takes several minutes;\n' "$VERSION"
    printf 'later runs reuse the image.\n'
    docker build --quiet --platform linux/amd64 -f "$HERE/Dockerfile.source" \
        -t "$QUICKSTART_IMAGE" "$REPO_ROOT" >/dev/null
}

# Prefer the published image, then a local build from the release's signed
# assets (no compiling), then a source build for unreleased versions.
choose_image() {
    if [ "$FROM_SOURCE" = 1 ]; then
        build_from_source
        return
    fi
    QUICKSTART_IMAGE="${QUICKSTART_IMAGE:-ghcr.io/coldctl/coldctl-quickstart:$VERSION}"
    if docker image inspect "$QUICKSTART_IMAGE" >/dev/null 2>&1; then
        return
    fi
    printf 'Getting the coldctl %s quickstart image...\n' "$VERSION"
    if docker pull --quiet --platform linux/amd64 "$QUICKSTART_IMAGE" >/dev/null 2>&1; then
        return
    fi
    if curl -fsSIL -o /dev/null "https://github.com/coldctl/coldctl/releases/download/v$VERSION/SHA256SUMS" 2>/dev/null; then
        printf 'Building it from the signed v%s release assets (about two minutes, no compiling)...\n' "$VERSION"
        docker build --quiet --platform linux/amd64 --build-arg "COLDCTL_VERSION=$VERSION" \
            -t "$QUICKSTART_IMAGE" "$HERE" >/dev/null
        return
    fi
    printf 'coldctl %s is not released yet.\n' "$VERSION"
    build_from_source
}

printf '\n%sStarting Postgres (2 years of synthetic orders), a local S3 bucket and coldctl...%s\n' "$BOLD" "$RESET"
choose_image
export QUICKSTART_IMAGE
"${COMPOSE[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" up --detach --quiet-pull coldctl

printf '\nThe demo database right now:\n'
table_sizes

step "Initialize local state" \
    "coldctl keeps its configuration and job history in a local SQLite file."
coldctl init

step "Add the Postgres source" \
    "Only the name of the password variable is saved, never the password."
coldctl source add postgres --name shop \
    --url 'postgres://shop@postgres:5432/shop?sslmode=disable' --password-env PGPASSWORD
printf '%s(sslmode=disable is for this local container only; TLS is required by default.)%s\n' "$DIM" "$RESET"

step "Test the connection"
coldctl source test shop

step "Analyze: what could you move out? (read-only)" \
    "Uses catalog metadata and planner statistics. No table rows are scanned or changed."
coldctl analyze shop

step "Add the archive bucket (S3-compatible)" \
    "Archives go to storage you own. Here it is a throwaway local S3 emulator."
coldctl destination add s3 --name bucket --bucket "$BUCKET" --region us-east-1 \
    --prefix "$PREFIX" --endpoint http://127.0.0.1:9000 --allow-http
coldctl destination test bucket

step "Create a policy: completed orders older than 30 days" \
    "Policies are saved locally. Deletion is opt-in and off by default."
coldctl policy create --name old-orders --source shop --destination bucket \
    --schema shop --table orders --time-column created_at --older-than-days 30 \
    --equals-column status --equals-value completed --batch-size 1000

step "Dry run: plan the archive" \
    "Checks the table, key and types and estimates rows. Writes nothing."
coldctl archive plan old-orders

step "Archive to Parquet" \
    "Completed orders do not change, so we assert --source-stability immutable-rows."
# Copy the output to the terminal through an inherited descriptor: tee /dev/stderr
# would reopen (and truncate) a log file when the demo's output is redirected.
exec 3>&2
RUN_OUTPUT="$(coldctl archive run old-orders --source-stability immutable-rows 2>&1 | tee >(cat >&3))"
exec 3>&-
JOB="$(printf '%s\n' "$RUN_OUTPUT" | sed -n 's/.*Archive job \([0-9A-Za-z-]*\):.*/\1/p' | head -n 1)"
[ -n "$JOB" ] || die "could not find the archive job ID in the output above"

step "Verify the archive" \
    "Re-reads every Parquet file from the bucket and checks it against the manifest."
coldctl archive verify "$JOB"

step "Look in the bucket" \
    "Plain Parquet files plus a manifest, under s3://$BUCKET/$PREFIX/$JOB/"
duckdb_setup
duckdb_query "SELECT count(*) AS parquet_files FROM glob('s3://$BUCKET/$PREFIX/$JOB/*.parquet');"
duckdb_query "SELECT file FROM glob('s3://$BUCKET/$PREFIX/$JOB/*') ORDER BY file LIMIT 5;"

step "Query the archive with DuckDB" \
    "No coldctl needed to read your data. Numbers and timestamps are stored as exact text, so cast them in queries."
ARCHIVE="read_parquet('s3://$BUCKET/$PREFIX/$JOB/*.parquet')"
duckdb_query "SELECT count(*) AS archived_orders, left(min(created_at), 10) AS oldest, left(max(created_at), 10) AS newest,
  sum(CAST(total AS DECIMAL(14,2))) AS revenue FROM $ARCHIVE;"
duckdb_query "SELECT left(created_at, 7) AS month, count(*) AS orders, sum(CAST(total AS DECIMAL(14,2))) AS revenue
  FROM $ARCHIVE GROUP BY month ORDER BY month DESC LIMIT 6;"
duckdb_query "SELECT id, left(created_at, 10) AS created, status, total, currency FROM $ARCHIVE
  WHERE customer_id = 4242 ORDER BY id LIMIT 5;"

if [ "$DELETE" = 1 ]; then
    step "Delete the archived rows from Postgres (opt-in)" \
        "Each row is compared with the archive before it is deleted; a mismatch rolls back its batch."
    coldctl archive delete "$JOB" --confirm-delete --confirm-original-source
    printf '\nDeleted rows leave free space that Postgres reuses for new rows. To hand it back\n'
    printf 'to the OS in this demo we run plain Postgres VACUUM FULL, which locks the table.\n'
    printf 'On a production database, use pg_repack or a maintenance window.\n'
    printf '%s$ psql -c "VACUUM FULL ANALYZE shop.orders"%s\n' "$DIM" "$RESET"
    psql_shop "VACUUM FULL ANALYZE shop.orders;"
    printf '\nThe demo database now:\n'
    table_sizes
fi

printf '\n%s%sDone.%s Archive job %s is verified in s3://%s/%s/%s/\n' \
    "$BOLD" "$GREEN" "$RESET" "$JOB" "$BUCKET" "$PREFIX" "$JOB"
if [ "$DELETE" = 1 ]; then
    printf 'The archived orders were removed from Postgres only after the row-by-row check.\n'
else
    printf 'Nothing was deleted: Postgres still has every row.\n'
    printf 'See verified deletion too:   %s --delete\n' "$0"
fi
cat <<EOF
Look around:                 docker compose -f $HERE/compose.yaml exec coldctl coldctl jobs list
Clean up:                    $0 down
EOF
