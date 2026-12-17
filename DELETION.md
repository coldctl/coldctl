# Verified source deletion

Archiving never deletes. Deleting source rows is a separate, opt-in step that runs
only against a completed archive job, and only after that archive verifies.

```sh
coldctl archive verify <job-id>
coldctl archive delete <job-id> --confirm-delete --confirm-original-source
coldctl archive deletion-status <job-id>
```

`archive delete` removes unchanged source rows only after verifying their completed
archive. Use `--max-batches <n>` to bound one attempt. Verified deletion is
available for PostgreSQL, MySQL, MongoDB and SQL Server sources. The sections below
describe how PostgreSQL, MySQL and SQL Server deletion lock, compare and roll back.

## PostgreSQL

PostgreSQL verified deletion uses one `DELETE ... RETURNING` per bounded batch
and compares the exact deleted row versions against the verified archive before
committing. Any mismatch rolls back the entire batch; missing rows are counted
for safe replay. A `SHARE UPDATE EXCLUSIVE` table lock protects schema and safety
checks while allowing ordinary writes to unrelated rows. Target rows remain
locked until commit, and the table guard can contend with VACUUM and DDL.
The two-second lock timeout bounds lock waits. Archive integrity, source identity,
schema, trigger and foreign-key checks still apply.

## MySQL

MySQL verified deletion uses a READ COMMITTED InnoDB transaction, bounded
primary-key locking reads and one bulk delete per batch. Metadata locks protect
schema, trigger and incoming foreign-key checks while permitting unrelated DML.
Only locked rows whose complete values match the archive are deleted; mismatches
roll back the batch. Target-row writers and DDL can still contend. Direct TRIGGER
and PROCESS privileges are required for safety inspection. Unrelated database
privilege revokes are accepted; target-database or ambiguous revokes fail closed.

MySQL single-job deletion conservatively blocks every incoming foreign key, including
`CASCADE`, `SET NULL`, self references and empty child tables. It does not assume
children were archived by another job. Every deletion batch checks authoritative
InnoDB metadata while holding a write-compatible metadata lock on the parent;
unreadable metadata fails closed and requires appropriate PROCESS privileges.
Foreign key checks must remain enabled. Archive-only remains available, but
explicit coordinated deletion is described below. Relationship
discovery applies to MySQL, PostgreSQL and SQL Server; rebuild the CLI and matching connector
together when upgrading from a development build.

## SQL Server

SQL Server verified deletion uses a READ COMMITTED transaction per bounded batch
(at most 400 keys). It first takes `UPDLOCK` row locks on the batch's archived
keys. The table intent lock this holds until commit blocks schema modification,
including creating a trigger or adding or dropping a foreign key that references
the table, while unrelated inserts and updates continue. Under that lock each batch
rechecks source identity, columns, primary key and object ID, then refuses the
batch if the table has any trigger or any incoming foreign key, including
`CASCADE`, `SET NULL` and self references. Only locked rows whose complete values
match the archive are deleted; any mismatch rolls back the batch, and missing rows
are counted as absent for safe replay. Triggers and foreign keys are checked again
after the `DELETE`, before `COMMIT`.

SQL Server hides triggers and foreign keys from logins that cannot see their
definitions, so deletion requires `VIEW DEFINITION` on the database in addition to
`SELECT` and `DELETE` on the table, and fails closed without it. Tables with
incoming foreign keys are deleted only as parents of a coordinated group (below).

**Live values.** With `--source-stability live-values`, a SQL Server deletion batch
locks its archived keys, then compares every locked row with the archive and
re-evaluates the retention filter on it. Rows that changed or are no longer
eligible are deferred rather than deleted, and the batch continues; missing rows
count as absent. The rows stay locked until `COMMIT`, so a deferral cannot race
an update. Live values need `DELETE` on the table and `VIEW DEFINITION` already at
export, and refuse tables with triggers or any incoming foreign key.

## Oracle

Oracle verified deletion uses one READ COMMITTED transaction per bounded batch (at
most 400 keys). It first locks the batch's archived keys with
`SELECT ... FOR UPDATE WAIT`, waiting at most the lock timeout (rounded up to whole
seconds) for application transactions before the batch fails with nothing
deleted. Under those row locks each batch rechecks source identity (DBID, unique
database name and container), columns, primary key and object ID, then refuses the
batch if the table has any trigger or any incoming foreign key, including
`ON DELETE CASCADE` and `SET NULL`. Oracle hides other schemas' triggers and
constraints from the `ALL_` views, so these checks read `DBA_TRIGGERS` and
`DBA_CONSTRAINTS` and deletion is refused when the login cannot. Only locked rows
whose complete values match the archive are deleted; any mismatch rolls back the
batch, and missing rows are counted as absent for safe replay. Triggers and
foreign keys are checked again after the `DELETE`, before `COMMIT`.

Grant the deleting login `CREATE SESSION`, `SELECT` and `DELETE` on the table, and
read access to the two dictionary views, for example:

```sql
GRANT CREATE SESSION TO coldctl_deleter;
GRANT SELECT, DELETE ON sales.orders TO coldctl_deleter;
GRANT SELECT_CATALOG_ROLE TO coldctl_deleter;
```

**Table groups.** `archive group-run --select-children` and `group-delete` work as for
the other engines. Child selection stores archived parent keys in session-private
temporary tables, which Oracle allows only with the `CREATE TABLE` privilege (no
quota is needed; nothing permanent is created). A parent with incoming foreign
keys is deleted after its children, and only when every incoming key is
`ON DELETE NO ACTION`: an Oracle row lock does not stop a new child insert, but a
`NO ACTION` key makes the parent `DELETE` wait for, and then fail on, any child
that references it, so no unarchived child is removed or changed. `CASCADE` and
`SET NULL` keys are refused. Each batch also checks under its locks that no child
row references the parents it is about to delete.

**Live values.** `--source-stability live-values` archives a single table that may keep
changing. Each deletion batch re-evaluates the retention filter on the locked rows
and defers rows that changed, grew past the size limit or are no longer eligible;
they stay in the table for a later run. It needs `DELETE` on the table (or
ownership) and refuses triggers and incoming foreign keys.

## Coordinated MySQL and PostgreSQL policies

Create one retention policy per table, including every incoming child table.
By default each policy selects its own rows. Add `--select-children` to select
descendants through archived parent FK values instead. Confirm that all selected
tables remain quiescent during export.

```sh
coldctl archive group-run --policies orders items item_details --confirm-quiescent-source
coldctl archive group-run --policies orders items item_details --select-children --confirm-quiescent-source
coldctl archive group-delete --jobs ORDERS_JOB ITEMS_JOB DETAILS_JOB --confirm-delete --confirm-original-source
```

`group-run` archives and verifies every member without deleting anything.
`group-delete` re-verifies all archives before any deletion, orders descendants
before parents, and uses durable per-job deletion journals. Parent batches lock
their keys and check all incoming FK mappings against authoritative InnoDB
metadata. Any remaining reference blocks deletion: CASCADE and SET NULL must
never remove or alter unarchived children. Ordinary `archive delete` retains its
blanket incoming-FK refusal.

Groups support 2 to 32 distinct MySQL, PostgreSQL or SQL Server tables on one source. Cycles, self references,
missing visible child tables and incomplete/imported jobs are rejected. Hidden
metadata or unreadable child tables fail closed in the connector. Foreign key
enforcement must remain enabled for concurrent application writers.

This is resumable child-first work, not an atomic cross-table transaction: a
failure can leave already verified child rows deleted while parents remain.
Retry `group-delete` with the same job IDs after resolving the cause. If export
was interrupted, use `jobs list`, resume incomplete jobs and archive any remaining
policies individually before supplying all completed IDs. Archive immutability and
the existing original-source, trigger, schema and protection checks still apply.

With `--select-children`, roots use their normal retention/equality rules. Each
descendant instead selects the union of rows matching any archived in-group parent
FK tuple, regardless of the child's age or equality filter. New children of old
parents are included; old children of unselected parents are excluded. Multiple
FK matches do not duplicate a child row, composite FK order is preserved, and an
empty parent archive selects no children. Tables/policies remain explicit; child
policies currently still require a valid time column, although that filter is ignored.

Parents are archived and verified first. Their exact referenced values are streamed
in bounded batches into indexed, connection-local MySQL temporary tables; the source
account needs `CREATE TEMPORARY TABLES` as well as its normal read privileges.
No persistent source tables are created by selection. Temporary storage scales with
the referenced parent values, with up to 64 incoming selection FKs per child.
The saved child plan binds parent job IDs, manifest hashes, row counts and FK mappings.
Resume and shadow validation rebuild the selection from those verified archives;
keep parent jobs and archives available. Group deletion requires those exact parent
jobs and re-verifies all archives before deleting any rows. New children arriving
after the child archive still block parent deletion. This is not a live snapshot
or CDC mechanism; quiescence remains required through export/resume.

PostgreSQL supports the same group commands, automatic child selection, recurring
cycles and Gateway shadow gate. It uses typed, indexed temporary tables and needs
TEMP privilege on the database. Foreign-key columns must have identical built-in
types, modifiers and collations, with built-in equality. Groups still require a
single integer primary key on each member, ordinary non-partitioned tables and
source quiescence. Cycles, inheritance, RLS and user-triggered deletion are rejected.

SQL Server supports the same group commands, automatic child selection and
recurring cycles. Selection writes each archived parent tuple into an indexed
session temporary table (`#coldctl_sel_N`) created from the child's own columns,
so types and collations match; no permission beyond the normal read access is
needed, and nothing persistent is created. Parent deletion takes exclusive row
locks (`XLOCK`) on the batch's parent keys, so a concurrent child insert or update
that would reference them waits on its foreign key check until the batch commits,
also under read committed snapshot. It then counts every incoming foreign key in
`sys.foreign_keys` against the visible ones and reads each child table with
locking reads (`READCOMMITTEDLOCK`); any remaining reference, including through
`CASCADE` or `SET NULL`, rolls the batch back before `DELETE`.

PostgreSQL parent deletion uses READ COMMITTED, locks the selected parent rows
FOR UPDATE, and checks every incoming FK under metadata guards before DELETE.
It requires origin replication mode and enabled referential-integrity triggers.
Remaining children block both CASCADE and SET NULL; ordinary single-table deletion
continues to reject all incoming FKs. These locks permit ordinary writes to other
rows but can delay writers to selected parent keys and conflicting DDL/maintenance.

## Recurring parent-child archival

Run `coldctl init` to upgrade local state, then create a group schedule:

```sh
coldctl agent scheduler group create --policies orders items item_details --every-seconds 3600 --confirm-quiescent-source --confirm-original-source --delete-after-archive
coldctl agent scheduler run
coldctl agent scheduler group list
coldctl agent scheduler group show GROUP_ID
coldctl agent scheduler group retry GROUP_ID --confirm-original-source
coldctl agent scheduler group stop GROUP_ID
```

Automatic child selection is always enabled for recurring groups. Each cycle
freezes the root retention cutoff, archives parents before descendants, verifies
all member archives, then deletes child-first in bounded batches. Every deletion
slice re-verifies the full group. The next cycle starts only after every member's
deletion journal completes, followed by the configured delay (60 seconds minimum).
It rescans eligible roots, including backdated arrivals with smaller primary keys.
Local, S3, Azure Blob and GCS destinations use the existing archive paths.

The foreground worker must remain running; use a service manager for unattended
operation. Queue entries, archive job IDs, phase and deletion progress survive
worker restarts. Transient errors use the existing retry backoff; terminal errors
hold the whole group. Retry continues the same cycle. Stop prevents further cycles
and requests cancellation at a safe boundary; an in-flight batch may finish.
Policies are reserved while a group is active or failed. Configuration changes
hold the schedule; restore its original configuration before retrying.

All member tables must remain quiescent through each complete cycle and its
retries. This does not acquire a database-wide snapshot or coordinate application
writers. A late unarchived child blocks its parent; previously verified children
may already have been deleted. Keep every parent archive needed by descendants.
Existing source-protection checks still apply. To enable automatic Gateway shadow
validation, set `require_gateway_shadow: true` and an `automatic_shadow` entry for
**every member policy** in the source protection configuration. Each entry names
its Gateway dataset and read/refresh credential environment variables; see
[shadow configuration](SHADOW_VALIDATION.md). Partial group coverage blocks deletion.

Before deleting any member, the scheduler validates the whole group against the
source and Gateway, including newer children selected from archived parent keys.
A mismatch or Gateway failure holds the group before source deletion. Retry keeps
the same jobs. Once a member has begun verified deletion, its manifest-bound receipt
supports further slices and recovery without comparing already deleted source rows.
Unstarted members require current passing reports. Cached valid evidence can be
reused; this is not a requirement for continuous Gateway availability after approval.
Quiescence and immutable archives remain required. Full archive verification still
runs before every deletion slice; large groups and archives need performance testing.

See also [the long-running scheduler](SCHEDULER.md) and [shadow validation](SHADOW_VALIDATION.md).
