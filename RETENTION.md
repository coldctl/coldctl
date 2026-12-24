# Archive retention and legal hold

Coldctl can keep each archive for a fixed period, block its removal with legal
holds, and then dispose of it with a signed record of what was removed.
Retention is off by default. Without it, archives are kept forever and coldctl
never deletes an archive object.

Supported destinations: S3 (and S3-compatible storage) and local directories.
Azure Blob Storage and Google Cloud Storage refuse retention settings for now.

## Retention period

Give the policy a period:

```bash
coldctl policy create --name orders --source pg --destination archive-s3 \
  --table orders --time-column created_at --older-than-days 365 \
  --keep-archive-days 2555
```

Each archive job gets a fixed **retain-until** date: the job's cutoff plus
`--keep-archive-days`.
- The cutoff is the moment every archived row is older than, so no row is
  disposed before its own period ends. Rows archived late are kept longer.
- The date is part of the signed manifest, and changing a policy affects only
  later jobs.
- Jobs whose cutoff coldctl cannot read are kept and shown as blocked.

```bash
coldctl retention status
```

This lists every job with its retain-until date and one of these states:

| State | Meaning |
|---|---|
| `kept_forever` | the policy has no retention period |
| `retained` | inside its period |
| `held` | past its date, but a legal hold covers it |
| `blocked` | past its date, but something else prevents disposal (see the reason) |
| `expired` | due for disposal |
| `disposing` | disposal started but did not finish |
| `disposed` | removed |

## Legal holds

```bash
coldctl retention hold create case-2291 --policy orders --reason "Litigation hold, ticket LEGAL-88"
coldctl retention hold create audit-q3 --job JOB_ID --reason "Auditor request"
coldctl retention hold list --all
coldctl retention hold release case-2291 --reason "Matter closed"
```

- A policy hold covers every job archived under that policy name, including
  later ones. An active hold blocks disposal of every job it covers.
- Holds cannot be edited or deleted, only released once. Each create and
  release records the operating-system user, time and reason.

## Disposal

```bash
coldctl retention dispose               # lists what is due, removes nothing
coldctl retention dispose --confirm     # removes it
coldctl retention dispose --job JOB_ID --confirm
```

A job is disposed only when all of these hold:
- it completed and was verified with `coldctl archive verify`
- its retain-until date has passed
- no active hold covers it
- it has no unfinished source deletion

Imported archives are never disposed.

Disposal works in this order:
1. Records the disposal in local state first.
2. Removes each batch and then the manifest. Each object is removed by its
   recorded version, so the data itself is removed, not just hidden behind a
   delete marker. Other versions written at the same key are left alone.
3. Checks that every recorded version is gone.
4. Writes a disposal record to `disposals/<job>.json` in the destination. It
   lists each removed object with its key, version, size and SHA-256, plus the
   row count, the retain-until date and who disposed it. When manifest signing
   is configured (`COLDCTL_ARCHIVE_BINDING`, `COLDCTL_ARCHIVE_SIGNING_SEED`), the
   record is signed with the same key under its own signature domain
   (`coldctl-disposal-v1`).

If disposal is interrupted, `coldctl retention dispose --confirm` finishes it.
A hold placed while a disposal is in progress stops it before the next object.
Verify, restore and source deletion refuse disposed and disposing jobs.

The local history of holds and disposals is append-only: database triggers
refuse edits and deletes.

## S3 Object Lock

Coldctl's own checks protect archives only from coldctl. To protect them from
anyone holding the bucket credentials, let coldctl write every archive object
under S3 Object Lock:

```bash
coldctl destination add s3 --name archive-s3 --bucket my-locked-bucket \
  --region eu-west-1 --object-lock compliance
coldctl destination test archive-s3
```

- The bucket must be created with Object Lock enabled, which also enables
  versioning. `destination test` refuses a bucket without it.
- A bucket default retention is not needed, and it must not apply to access
  probes, which coldctl deletes.
- Every batch and manifest is written with retention until the job's
  retain-until date. Policies on this destination must set
  `--keep-archive-days`, and it must be longer than `--older-than-days`,
  because S3 cannot lock an object until a date that has already passed.
- In `compliance` mode nobody, including the account root user, can shorten
  retention or delete a locked version before its date. In `governance` mode,
  users with `s3:BypassGovernanceRetention` can. Coldctl never bypasses
  retention.
- Legal holds are also set on the objects in storage. A hold active when a job
  starts is written with its objects, and `hold create` adds it to existing
  objects. `hold release` clears it only when no other active hold covers the
  job. If storage refuses, the command reports it and the hold still blocks
  disposal.

Permissions needed on the archive prefix, in addition to those in
[SINKS.md](SINKS.md):
- `s3:PutObjectRetention` and `s3:PutObjectLegalHold`
- `s3:GetBucketObjectLockConfiguration` on the bucket
- `s3:DeleteObjectVersion`, only for the identity that runs
  `retention dispose`

Without Object Lock, disposal also needs `s3:DeleteObject`.

## Not done yet

- Azure immutability and GCS object retention.
- Extending a job's retain-until date after it is written.
- Disposal from the scheduler. Run `retention dispose --confirm` from your own
  scheduler for now.
- The Archive Gateway showing disposal records.
- A third-party retention assessment, for example SEC 17a-4.
