-- Retention and legal hold (R2). Archives are disposed only by `coldctl retention dispose`.
CREATE TABLE retention_holds (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL CHECK(length(name) BETWEEN 1 AND 64),
    scope TEXT NOT NULL CHECK(scope IN ('policy','job')),
    target TEXT NOT NULL CHECK(length(target) BETWEEN 1 AND 128),
    reason TEXT NOT NULL CHECK(length(reason) BETWEEN 1 AND 1000),
    created_at TEXT NOT NULL,
    created_by TEXT NOT NULL,
    released_at TEXT,
    released_by TEXT,
    release_reason TEXT,
    CHECK((released_at IS NULL) = (released_by IS NULL) AND (released_at IS NULL) = (release_reason IS NULL))
);
CREATE UNIQUE INDEX retention_holds_active_name ON retention_holds(name) WHERE released_at IS NULL;
CREATE TRIGGER retention_holds_released_once BEFORE UPDATE ON retention_holds
WHEN OLD.released_at IS NOT NULL OR NEW.id IS NOT OLD.id OR NEW.name IS NOT OLD.name
    OR NEW.scope IS NOT OLD.scope OR NEW.target IS NOT OLD.target OR NEW.reason IS NOT OLD.reason
    OR NEW.created_at IS NOT OLD.created_at OR NEW.created_by IS NOT OLD.created_by
BEGIN SELECT RAISE(ABORT, 'legal holds change only by release'); END;
CREATE TRIGGER retention_holds_kept BEFORE DELETE ON retention_holds
BEGIN SELECT RAISE(ABORT, 'legal holds are never deleted'); END;

CREATE TABLE archive_disposals (
    job_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(id),
    state TEXT NOT NULL CHECK(state IN ('pending','completed')),
    retain_until TEXT NOT NULL,
    objects_json TEXT NOT NULL,
    record_json TEXT NOT NULL,
    started_at TEXT NOT NULL,
    completed_at TEXT,
    CHECK((state = 'completed') = (completed_at IS NOT NULL))
);
CREATE TRIGGER archive_disposals_forward BEFORE UPDATE ON archive_disposals
WHEN OLD.state = 'completed' OR NEW.job_id IS NOT OLD.job_id OR NEW.objects_json IS NOT OLD.objects_json
    OR NEW.record_json IS NOT OLD.record_json OR NEW.retain_until IS NOT OLD.retain_until
BEGIN SELECT RAISE(ABORT, 'disposals only move from pending to completed'); END;
CREATE TRIGGER archive_disposals_kept BEFORE DELETE ON archive_disposals
BEGIN SELECT RAISE(ABORT, 'disposal records are never deleted'); END;

CREATE TABLE retention_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    actor TEXT NOT NULL,
    action TEXT NOT NULL CHECK(action IN ('hold_created','hold_released','disposal_started','disposal_completed')),
    subject TEXT NOT NULL,
    detail_json TEXT NOT NULL
);
CREATE TRIGGER retention_events_append_only_update BEFORE UPDATE ON retention_events
BEGIN SELECT RAISE(ABORT, 'retention events are append-only'); END;
CREATE TRIGGER retention_events_append_only_delete BEFORE DELETE ON retention_events
BEGIN SELECT RAISE(ABORT, 'retention events are append-only'); END;
