# Archive retention and legal hold (roadmap R2): design draft

Status: phase 1 (S3 and local directories) is built in the Agent. User
documentation is [RETENTION.md](RETENTION.md). Where this draft and the code
differ, the code and RETENTION.md win. Specifically:
- `retention extend` and `--dispose-expired` in the scheduler are not built.
- A hold placed after a job starts reaches that job's storage objects only
  through `hold create`.
- Object Lock writes are refused when the retain-until date has already passed.
- The Gateway side has not started.

## Done when (from the roadmap)

- Retention per dataset, with holds that block expiry.
- A disposal record.
- A tamper-evident audit log. The Gateway part is done (`src/audit_chain.rs`, anchors).
- S3 Object Lock or Azure immutability set by the Agent.

## What exists today

- The Agent writes `<job>/batch-NNNNNNNN.parquet` and `<job>/manifest.json`
  create-only. It records each object's size, SHA-256 and provider version, and
  can sign the manifest (Ed25519, `COLDCTL_ARCHIVE_SIGNING_SEED`).
- The Agent never deletes archive objects. Immutability, lifecycle and
  retention are left to the customer (SINKS.md).
- The Gateway only reads storage. It finds archives by listing manifests.
- The Agent uses `object_store` 0.14.2. Plain `delete` cannot name a version, so
  on a versioned bucket it only adds a delete marker and the data stays.
  0.14's presigned URLs can sign extra query parameters and headers, which is
  enough for `DELETE ?versionId=`, `PUT ?retention` and `PUT ?legal-hold` on
  S3 without adding the AWS SDK.

## Model

### Retention rule

- New optional policy field `keep_archive_days` (1–36500). Leaving it out
  keeps today's behaviour: archives are kept forever and never disposed.
- Each job gets a fixed `retain_until = cutoff_utc + keep_archive_days`.
  - `cutoff_utc` is at or after every archived row's time value, so no row is
    disposed before its own retention period ends. The rule is conservative,
    not exact.
  - It is written into the job and the signed manifest at archive time.
  - Changing the policy affects new jobs only. An existing job's date can be
    extended (`retention extend`) but never shortened, which matches how Object
    Lock works.

### Legal holds

- `coldctl retention hold create NAME (--policy P | --job J) --reason TEXT`
- `coldctl retention hold release NAME --reason TEXT`
- `coldctl retention hold list`
- Holds live in Agent state. Every create and release is kept in an
  append-only history table with time, reason and OS user.
- An active hold blocks disposal of every job it covers.
- Where storage supports it (S3 Object Lock legal hold), the hold is also set
  on each covered object. Then a compromised Agent host still cannot delete it.
  The hold is released in storage only when no other active hold covers it.

### Disposal

- `coldctl retention dispose` lists what would be disposed, and why the rest
  is kept.
- `coldctl retention dispose --confirm` disposes. The scheduler can do it too,
  only if `--dispose-expired` was given when the recurring schedule was created.
- A job is disposed only when all of these hold:
  - it completed and verified
  - now ≥ `retain_until`
  - no active hold covers it
  - it has no source deletion pending or in progress, because that deletion
    relies on the archive
- Steps (resumable after a crash; the record is written to state first):
  1. Record `disposal pending` in state, with the object list from the job.
  2. Delete each batch object by its recorded version. That removes the data,
     not just the key. Delete the manifest last.
  3. Check that each version now returns not found.
  4. Write a signed disposal record, create-only, to
     `disposals/<job>.json`. It holds:
     - format, job id, tenant/dataset binding and policy
     - each key, version, SHA-256 and size
     - row count, `retain_until`, holds checked (none active)
     - `disposed_at` and the Agent version
     - an Ed25519 signature with the manifest signing key
  5. Mark the job `disposed` in state. Restore and verify then refuse it with
     a clear message.
- An object without a recorded version, on an unversioned bucket, is deleted
  by key.
- Object Lock refusing a delete is reported as "still locked until X". It is
  never forced. Governance bypass is not offered.

### Object Lock and immutability set by the Agent

- New optional destination setting `lock = "compliance" | "governance"`.
  - With it set, each object is written with retention until the job's
    `retain_until`, and the policy must have `keep_archive_days`.
  - `destination test` checks that the bucket has Object Lock and versioning
    enabled, and refuses if not.
- `retention extend` raises retention on the objects. Storage never allows
  shortening in compliance mode.
- Without `lock`, today's behaviour stays. Disposal still works, but only the
  Agent's own checks protect the data.

### Gateway

- Lists `disposals/` and shows disposed jobs in the catalog with their signed
  record. A disposed job no longer causes a missing-object error.
- Rejects disposal records whose signature does not match the binding's key,
  as it does for manifests.
- Optional `[retention] serve_expired = false`: stop serving rows past
  `retain_until` even before disposal, unless a hold marker covers them. The
  Agent publishes hold markers under `holds/`.
- Audit-log entries for disposal-record discovery go into the tamper-evident
  chain.

## Provider phases

1. **S3 and the local directory.** S3 uses Object Lock retention headers on
   `PUT`, version-specific `DELETE`, and `PUT ?legal-hold`. All of it can be
   tested against moto, which supports Object Lock. Azure and GCS
   destinations refuse `keep_archive_days` until they are done.
2. **Azure.** Version-level immutability (`x-ms-immutability-policy-*` on Put
   Blob), legal hold (`comp=legalhold`) and version delete. A SAS cannot sign
   these extra parameters, so this needs its own client calls. Azurite's
   support for immutability needs checking first.
3. **GCS.** Object retention and event-based or temporary holds.

## Out of scope

- A third-party retention assessment (SEC 17a-4).
- Retention for documents restored to a new table.
- Bucket creation and bucket-level Object Lock configuration.

## Open decision: where the code lives

The Agent is Apache-2.0 and public, and R2 is listed as an enterprise feature.
Options:

- **Public Agent.** Simplest, and retention is safer when anyone can audit it.
  The enterprise value then comes from the Gateway side and support.
- **Private Agent build.** This needs extension hooks in the Agent like the
  Gateway's, around job state, the scheduler and the CLI. That is a much larger
  change to a codebase that has no plugin seams today.
