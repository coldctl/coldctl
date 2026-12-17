-- Admit Oracle sources. Only the engine CHECK changes; rows, IDs and every
-- reference to sources(id) are preserved (foreign keys are validated afterwards).
CREATE TABLE sources_v2 (
    id TEXT PRIMARY KEY NOT NULL,
    name TEXT NOT NULL UNIQUE,
    source_type TEXT NOT NULL CHECK (source_type IN ('postgres','mysql','mongodb','sqlserver','oracle')),
    connection_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
INSERT INTO sources_v2 SELECT id, name, source_type, connection_json, created_at FROM sources;
DROP TABLE sources;
ALTER TABLE sources_v2 RENAME TO sources;
