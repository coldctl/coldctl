# Contributing to coldctl

Thanks for helping. Bug reports, docs fixes and pull requests are all welcome.

## Report a bug or ask a question

Open an issue at <https://github.com/coldctl/coldctl/issues>. Include:

- `coldctl --version` and your OS.
- The database engine and version (for example PostgreSQL 15 on RDS).
- The command you ran and its output. Remove hostnames, credentials and data.

Please do not post security vulnerabilities in a public issue. Open an issue
asking for a private contact and a maintainer will reach out.

## Build from source

You need Rust 1.89.0 (CI pins this toolchain) and your platform's native build
tools. SQLite is bundled.

```bash
git clone https://github.com/coldctl/coldctl
cd coldctl
cargo build --workspace --locked
```

The workspace is split into crates:

| Crate | Role |
| --- | --- |
| `coldctl` | The CLI |
| `coldctl-core` | Local archive, verification, deletion and state |
| `coldctl-cloud` | Optional metadata sync |
| `coldctl-connector-protocol`, `coldctl-connector-runtime` | Host/connector protocol |
| `coldctl-connector-postgres`, `-mysql`, `-mongodb` | Database connectors (separate executables) |

### Run against a local database

Database commands need a connector executable. Debug builds can use an
unsigned one:

```bash
cargo build --workspace
export COLDCTL_ALLOW_UNVERIFIED_CONNECTOR=1
export COLDCTL_POSTGRES_CONNECTOR="$PWD/target/debug/coldctl-connector-postgres"
./target/debug/coldctl --data-dir /tmp/coldctl-dev init
```

`examples/postgres-demo.sql` creates a small demo dataset, and
`deploy/docker/compose.yaml` runs the agent in Docker. Release builds refuse
unsigned connectors.

## Before you open a pull request

Run the same checks as CI's `local` job:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
python scripts/package.py --check-inputs
python scripts/test_package.py
python scripts/test_release.py
```

Integration tests against real PostgreSQL, MySQL, MongoDB, S3, Azure and GCS
are marked `#[ignore]` and need fixtures. See `.github/workflows/ci.yml` for
the containers and environment variables each job uses; CI runs them on every
pull request.

Guidelines:

- Keep pull requests focused. One change per PR is easiest to review.
- Add or update tests for behavior changes, especially anything that touches
  verification or deletion. Deletion must stay opt-in and must never remove a
  row that was not verified against the archive.
- Never commit credentials, keys or real data. Test fixtures use throwaway
  values only.
- Update the README or docs when user-facing behavior changes.

## Releases

Maintainers: see [RELEASING.md](RELEASING.md) for qualification, signing and
publishing.

## License

By contributing, you agree that your contributions are licensed under the
[Apache-2.0](LICENSE) license.
