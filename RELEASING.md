# Releasing coldctl

This guide is for maintainers. It covers how coldctl is packaged, qualified,
signed and published. Users installing coldctl should start with the
[README](README.md) or `scripts/install.sh`.

## What ships

The base agent (`coldctl`) and the PostgreSQL, MySQL, MongoDB, SQL Server and
Oracle connectors (`coldctl-connector-postgres`, `coldctl-connector-mysql`,
`coldctl-connector-mongodb`, `coldctl-connector-sqlserver`,
`coldctl-connector-oracle`) ship as separate packages. The Oracle package also
carries Oracle Instant Client Basic Light, fetched at a pinned version and
checksum by `scripts/oracle_client.py`, unmodified and with Oracle's license.

Supported package targets:

| Target | Runner | Archive |
| --- | --- | --- |
| `x86_64-unknown-linux-gnu` | `ubuntu-24.04` | `.tar.gz` |
| `x86_64-pc-windows-msvc` | `windows-2022` | `.zip` |

Linux packages are built on Ubuntu 24.04. Older glibc distributions are not
qualified. The connector registry only recognizes these two platforms
(`coldctl_core::connectors::model::platform`).

### Package contents

`scripts/package.py` builds each package. Every package contains the
executable, license, README, lockfile, `INSTALL.txt` and `BUILD-INFO.json`.
Operator guides that are maintained outside this repository are optional; the
build inventory in `BUILD-INFO.json` lists which guides are included or
omitted. Packaging never reads the external documentation directory. Current
operator instructions are at <https://www.coldctl.com/docs>.

### Release asset names

For a release `v<version>`, `scripts/release.py prepare` publishes:

- `<component>-<version>-<target>.tar.gz` (Linux) and
  `<component>-<version>-<target>.zip` (Windows), for each of `coldctl` and the
  three connectors. Each archive holds one top-level directory named
  `<component>-<version>-<target>/`.
- Stable aliases for the base agent: `coldctl-linux-x64.tar.gz` and
  `coldctl-windows-x64.zip`. Website links use these so they work without a
  per-version update.
- `connector-registry.zip`: the signed offline connector registry, plus the
  same files flattened as `metadata--*` and `targets--*` assets so that
  `https://github.com/coldctl/coldctl/releases/latest/download/` works as the
  online registry URL.
- `root.json`: the public TUF root (a copy of the committed `release/root.json`).
- `release.json`: version, tag, commit, root fingerprint and every asset's
  SHA-256 and size.
- `SHA256SUMS`: SHA-256 of every asset, in `sha256sum` format. It carries a
  GitHub build-provenance attestation.

`scripts/install.sh` depends on the versioned Linux archive name,
`SHA256SUMS`, `root.json`, and the archive layout
`coldctl-<version>-x86_64-unknown-linux-gnu/coldctl`. Update the script if any
of these change. It also pins the SHA-256 of `release/root.json`; update
`ROOT_SHA256` in the script as part of any root rotation.

## Qualification (no publication)

After pushing your changes, run **distribution check (no publication)**
(`.github/workflows/distribution-check.yml`) from GitHub Actions.

It runs the reusable CI checks (`ci.yml`) and builds the base agent and all
three separate connectors on Windows and Linux. Download the
`qualification-<commit>-<target>` artifacts from the workflow run within 14
days. These are unsigned qualification packages. They are not a published
release or an installable signed connector registry.

The same workflow also runs an unsigned, informational macOS job on Apple
silicon (`aarch64-apple-darwin`, `macos-15`). It packages the base agent and the
PostgreSQL connector with `scripts/package.py` and runs the connector registry
tests. It does not gate the Windows/Linux packages.

### Adding macOS to releases

Agents from 0.1.4 recognise `aarch64-apple-darwin` and skip catalog entries for
platforms they do not know. Agents up to 0.1.3 instead reject the whole signed
catalog if any entry has an unknown platform, and they read the same
`releases/latest/download/` registry. Adding macOS packages to the release
matrix (`release.yml`) would therefore break connector installs for every
0.1.1–0.1.3 user. Add the macOS matrix entry only once that is acceptable, for
example at a release that also requires agents >= 0.1.4 (connector packages
declare their agent range in `scripts/connector_targets.py`).

## Publishing a release

The release workflow (`.github/workflows/release.yml`) runs on version tags
that match `Cargo.toml` (`v<version>`).

One-time setup, before the first release:

1. Configure the `release` GitHub environment with the
   `COLDCTL_TUF_ONLINE_KEY` secret. It must correspond to the existing
   `release/root.json`.
2. Review the environment's approval rules and the repository's Actions
   permissions.
3. Keep offline root keys private and preserve the existing trust root. The
   root key never enters CI.

For each release:

1. Run qualification first (see above).
2. Create the release tag `v<version>` when you are ready to publish.
3. The workflow validates the tag and signing bootstrap, runs CI, builds and
   attests the packages on both platforms, then the `publish` job (gated by
   the `release` environment) retrieves the previous stable registry, verifies
   history, signs the merged registry with the online key, smoke-tests the
   packaged Linux agent against the signed output, attests `SHA256SUMS`, and
   publishes. It refuses to overwrite an existing release, and stable versions
   must increase.

After `publish`, the `quickstart-image` job builds `examples/quickstart/Dockerfile`
from the assets just released (agent archive checked against `SHA256SUMS`,
PostgreSQL connector installed through the signed registry), smoke-tests it, and
pushes `ghcr.io/coldctl/coldctl-quickstart:<version>` (and `:latest` for stable
releases) with a build-provenance attestation. `scripts/demo.sh` pulls that tag.
The first time the package is created, set its visibility to public in the
GitHub package settings, or anonymous pulls fail and the demo falls back to a
local build.

The root fingerprint is pinned in `scripts/install.sh` and
`examples/quickstart/Dockerfile`; `scripts/test_release.py` checks both against
`release/root.json`.

Tags containing `-` are prereleases. Prereleases use their own signed offline
`connector-registry.zip` and an isolated `--data-dir`; the release notes give
that release's offline installation command. The
`releases/latest/download/` registry URL always resolves to the latest stable
release.

## Installing a release (what the release notes tell users)

1. Verify the attestation: `gh attestation verify SHA256SUMS --repo coldctl/coldctl`,
   then check the archive's SHA-256 against `SHA256SUMS`.
2. Extract the base agent into a version-specific directory and add it to
   PATH. Run `coldctl --version`, `coldctl init` and `coldctl status`.
3. Bootstrap connector trust using the exact root fingerprint in the release
   notes. Obtain `root.json` and independently verify its fingerprint against
   the committed `release/root.json`:

   ```text
   coldctl init
   coldctl connector registry --url https://github.com/coldctl/coldctl/releases/latest/download/ --root root.json --root-sha256 <ROOT_SHA256>
   coldctl connector install postgres --version <version>
   ```

   Replace `postgres` with `mysql` or `mongodb` as needed. Install only the
   connectors you need. Connector archives are not standalone installers; use
   `coldctl connector install`.

## Upgrades and rollback

Stop workers and back up state before upgrading. Rollback requires a matching
state backup; do not run an older binary against upgraded state.

## Connector development builds

Database commands require the separate connector executables. For
development, run `cargo build --workspace`, set
`COLDCTL_ALLOW_UNVERIFIED_CONNECTOR=1`, then set `COLDCTL_POSTGRES_CONNECTOR`
(or `COLDCTL_MYSQL_CONNECTOR`, `COLDCTL_MONGODB_CONNECTOR`) to the absolute
path of the built connector. This escape hatch exists only in debug builds.
Release builds refuse unverified connector executables and accept only signed,
installed packages.
