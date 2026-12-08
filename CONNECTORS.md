# Connectors and integrations

The base `coldctl` agent talks to databases through separate connector executables:
`coldctl-connector-postgres`, `coldctl-connector-mysql` and
`coldctl-connector-mongodb`. Release builds run only signed, installed connector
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
