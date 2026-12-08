-- Existing planner statistics for date/timestamp columns only. Never scans customer rows or
-- refreshes statistics. Values become UTC Unix epoch seconds; timestamp/date are read as UTC.
-- Leaf/regular tables prefer non-inherited statistics; partitioned parents only have inherited ones.
WITH cols AS (
  SELECT c.oid, n.nspname, c.relname, a.attname,
         COALESCE(NULLIF(t.typbasetype, 0), t.oid) = 'timestamptz'::regtype AS has_zone
  FROM pg_catalog.pg_class c
  JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
  JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
  WHERE c.oid = ANY($1)
    AND COALESCE(NULLIF(t.typbasetype, 0), t.oid) IN
        ('date'::regtype, 'timestamp'::regtype, 'timestamptz'::regtype)
), stats AS (
  SELECT DISTINCT ON (cols.oid, cols.attname)
         cols.oid, cols.attname, cols.has_zone, s.null_frac,
         s.histogram_bounds::text::text[] AS bounds,
         s.most_common_vals::text::text[] AS mcv,
         s.most_common_freqs
  FROM cols
  JOIN pg_catalog.pg_stats s
    ON s.schemaname = cols.nspname AND s.tablename = cols.relname AND s.attname = cols.attname
  ORDER BY cols.oid, cols.attname, s.inherited
)
SELECT stats.oid, stats.attname::text, stats.null_frac::float8,
       ARRAY(SELECT e.epoch FROM unnest(stats.bounds) WITH ORDINALITY AS v(value, position)
             CROSS JOIN LATERAL (SELECT CASE WHEN stats.has_zone THEN v.value::timestamptz
                                             ELSE v.value::timestamp AT TIME ZONE 'UTC' END AS ts) z
             CROSS JOIN LATERAL (SELECT CASE WHEN isfinite(z.ts) THEN date_part('epoch', z.ts)
                                             WHEN z.ts < 'epoch'::timestamptz THEN -1e300::float8
                                             ELSE 1e300::float8 END AS epoch) e
             ORDER BY v.position),
       ARRAY(SELECT e.epoch FROM unnest(stats.mcv) WITH ORDINALITY AS v(value, position)
             CROSS JOIN LATERAL (SELECT CASE WHEN stats.has_zone THEN v.value::timestamptz
                                             ELSE v.value::timestamp AT TIME ZONE 'UTC' END AS ts) z
             CROSS JOIN LATERAL (SELECT CASE WHEN isfinite(z.ts) THEN date_part('epoch', z.ts)
                                             WHEN z.ts < 'epoch'::timestamptz THEN -1e300::float8
                                             ELSE 1e300::float8 END AS epoch) e
             ORDER BY v.position),
       COALESCE(stats.most_common_freqs::float8[], ARRAY[]::float8[])
FROM stats
