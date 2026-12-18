//! Oracle DDL commits implicitly, so the journal, target table and their ownership
//! markers cannot be created atomically. The journal is created first, marked, and
//! records 'creating' until the target exists and is marked; a rerun adopts an
//! unmarked target only when it was created after the journal, is empty and has
//! exactly the archived columns. Data and progress always commit together.
use crate::{
    archive::key_type,
    oracle::{self, Conn, bad, integer, q, select_list, size_expr, table, write_expr},
};
use ::oracle::sql_type::{Blob, Clob, Nclob, ToSql};
use coldctl_core::{
    error::Error,
    source::{
        config::ResolvedConnection,
        connector::{RestoreProgress, RestoreSpec},
        oracle_types::{self, Family, ROW_BYTES},
    },
};
use sha2::{Digest, Sha256};
use std::io::Write;

/// Bind values per INSERT ALL statement.
const MAX_BINDS: usize = 1000;
/// Character data longer than this is bound as a temporary LOB.
const MAX_INLINE: usize = 32767;

pub struct RestoreSession {
    conn: Conn,
    spec: RestoreSpec,
    journal: String,
    target: String,
    target_id: i64,
    saved: RestoreProgress,
    in_transaction: bool,
}

fn marker(spec: &RestoreSpec) -> String {
    format!("coldctl:{}", spec.manifest_hash)
}

struct Found {
    created: String,
    comment: Option<String>,
}

fn find(conn: &Conn, schema: &str, name: &str) -> Result<Option<Found>, Error> {
    let row = conn.first(
        "SELECT TO_CHAR(o.created,'YYYYMMDDHH24MISS'), c.comments FROM all_objects o \
         LEFT JOIN all_tab_comments c ON c.owner=o.owner AND c.table_name=o.object_name \
         WHERE o.owner=:1 AND o.object_name=:2 AND o.object_type='TABLE'",
        &[&schema, &name],
    )?;
    row.map(|r| {
        Ok(Found {
            created: oracle::required(&r, 0)?,
            comment: oracle::text(&r, 1)?,
        })
    })
    .transpose()
}

fn comment(conn: &Conn, target: &str, owner: &str) -> Result<(), Error> {
    if !owner
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b':')
    {
        return Err(bad());
    }
    conn.execute(&format!("COMMENT ON TABLE {target} IS '{owner}'"), &[])?;
    Ok(())
}

impl RestoreSession {
    pub fn open(c: ResolvedConnection, spec: RestoreSpec) -> Result<Self, Error> {
        oracle::name(&spec.schema)?;
        oracle::name(&spec.table)?;
        let conn = oracle::connect(&c)?;
        let current = conn
            .first("SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM dual", &[])?
            .map(|r| oracle::required(&r, 0))
            .transpose()?
            .ok_or_else(bad)?;
        if spec.plan.connector_pin.as_ref().is_none_or(|p| p.id != "oracle")
            // Never restore into the database the archive was taken from.
            || spec.plan.safety.as_ref().is_none_or(|s| {
                s.source_identity.database_name.eq_ignore_ascii_case(&current)
            })
            || !coldctl_core::connectors::model::digest(&spec.manifest_hash)
            || spec.objects_created < 0
            || spec.rows_processed < 0
            || spec.table.starts_with("_coldctl_")
        {
            return Err(bad());
        }
        let target = table(&spec.schema, &spec.table);
        let name = format!(
            "_coldctl_restore_{:x}",
            Sha256::digest(format!("{}:{}", spec.schema, spec.table))
        );
        let name = name[..58].to_owned();
        let journal = table(&spec.schema, &name);
        let owned = marker(&spec);
        let mine = |f: &Option<Found>| {
            f.as_ref()
                .is_some_and(|f| f.comment.as_deref() == Some(&owned))
        };
        let journal_found = find(&conn, &spec.schema, &name)?;
        let target_found = find(&conn, &spec.schema, &spec.table)?;
        let create_target = |conn: &Conn| -> Result<(), Error> {
            let mut cols = Vec::new();
            for col in &spec.plan.columns {
                let (ty, _) = oracle_types::parts(&col.postgres_type)?;
                cols.push(format!(
                    "{} {ty}{}",
                    q(&col.name),
                    if col.nullable { "" } else { " NOT NULL" }
                ));
            }
            cols.push(format!("PRIMARY KEY ({})", q(&spec.plan.primary_key)));
            conn.execute(&format!("CREATE TABLE {target}({})", cols.join(",")), &[])?;
            comment(conn, &target, &owned)
        };
        // A session that failed right after creating the journal (for example without
        // tablespace quota) leaves it marked but empty. Nothing can have been restored
        // without its row, so it is written now, provided any target is still empty.
        if mine(&journal_found) && !spec.validate_only {
            let inserted = conn.execute(
                &format!(
                    "INSERT INTO {journal} (id,batches,row_count,completed,target_id,state) \
                     SELECT 1,0,0,0,NULL,'creating' FROM dual WHERE NOT EXISTS (SELECT 1 FROM {journal})"
                ),
                &[],
            )?;
            if inserted == 1 {
                if target_found.is_some()
                    && conn
                        .first(&format!("SELECT COUNT(*) FROM {target}"), &[])?
                        .and_then(|r| integer(&r, 0).ok().flatten())
                        != Some(0)
                {
                    conn.rollback()?;
                    return Err(not_owned());
                }
                conn.commit()?;
            }
        }
        match (&journal_found, &target_found) {
            (None, None) if !spec.validate_only => {
                conn.execute(
                    &format!(
                        "CREATE TABLE {journal}(id NUMBER(1) PRIMARY KEY, batches NUMBER(19) NOT NULL, \
                         row_count NUMBER(19) NOT NULL, completed NUMBER(1) NOT NULL, target_id NUMBER NULL, \
                         state VARCHAR2(16) NOT NULL)"
                    ),
                    &[],
                )?;
                comment(&conn, &journal, &owned)?;
                conn.execute(
                    &format!("INSERT INTO {journal} VALUES(1,0,0,0,NULL,'creating')"),
                    &[],
                )?;
                conn.commit()?;
                create_target(&conn)?;
            }
            // Interrupted before the target existed.
            (Some(_), None) if mine(&journal_found) && !spec.validate_only => create_target(&conn)?,
            // Interrupted between CREATE TABLE and its ownership comment.
            (Some(j), Some(t))
                if mine(&journal_found) && t.comment.is_none() && !spec.validate_only =>
            {
                let state = conn
                    .first(&format!("SELECT state FROM {journal} WHERE id=1"), &[])?
                    .map(|r| oracle::required(&r, 0))
                    .transpose()?;
                let empty = conn
                    .first(&format!("SELECT COUNT(*) FROM {target}"), &[])?
                    .and_then(|r| integer(&r, 0).ok().flatten())
                    == Some(0);
                let (columns, key, _) = oracle::schema(&conn, &spec.schema, &spec.table)?;
                if state.as_deref() != Some("creating")
                    || t.created < j.created
                    || !empty
                    || columns != spec.plan.columns
                    || key != spec.plan.primary_key
                {
                    return Err(not_owned());
                }
                comment(&conn, &target, &owned)?;
            }
            _ if mine(&journal_found) && mine(&target_found) => {}
            (Some(_), _) | (_, Some(_)) => return Err(not_owned()),
            _ => return Err(bad()),
        }
        let (columns, key, id) = oracle::schema(&conn, &spec.schema, &spec.table)?;
        if columns != spec.plan.columns || key != spec.plan.primary_key {
            return Err(bad());
        }
        let id = i64::from(id);
        let updated = conn.execute(
            &format!(
                "UPDATE {journal} SET target_id=:1, state='ready' WHERE id=1 AND (state='creating' OR target_id=:2)"
            ),
            &[&id, &id],
        )?;
        if updated != 1 {
            return Err(bad());
        }
        conn.commit()?;
        Ok(Self {
            conn,
            spec,
            journal,
            target,
            target_id: id,
            saved: RestoreProgress {
                batches: 0,
                rows: 0,
                completed: false,
            },
            in_transaction: false,
        })
    }

    pub(crate) fn conn(&self) -> &Conn {
        &self.conn
    }

    pub fn begin(&mut self, verify_count: bool) -> Result<RestoreProgress, Error> {
        if self.in_transaction {
            return Err(bad());
        }
        self.in_transaction = true;
        // The journal row lock serializes restores; a second one fails fast.
        let row = self
            .conn
            .first(
                &format!(
                    "SELECT batches,row_count,completed,target_id FROM {} WHERE id=1 AND state='ready' FOR UPDATE NOWAIT",
                    self.journal
                ),
                &[],
            )
            .map_err(|e| match e {
                Error::Archive(m) if m == oracle::LOCK_TIMEOUT => {
                    Error::Archive("Oracle restore target is busy")
                }
                other => other,
            })?
            .ok_or_else(bad)?;
        let get = |i| integer(&row, i)?.ok_or_else(bad);
        let (batches, rows_done, completed, target_id) = (get(0)?, get(1)?, get(2)?, get(3)?);
        if target_id != self.target_id
            || batches < 0
            || rows_done < 0
            || batches > self.spec.objects_created
            || rows_done > self.spec.rows_processed
            || !(0..=1).contains(&completed)
        {
            return Err(bad());
        }
        if verify_count {
            let count = self
                .conn
                .first(&format!("SELECT COUNT(*) FROM {}", self.target), &[])?
                .and_then(|r| integer(&r, 0).ok().flatten());
            if count != Some(rows_done) {
                return Err(bad());
            }
        }
        let (columns, key, id) = oracle::schema(&self.conn, &self.spec.schema, &self.spec.table)?;
        if i64::from(id) != self.target_id
            || columns != self.spec.plan.columns
            || key != self.spec.plan.primary_key
        {
            return Err(bad());
        }
        self.saved = RestoreProgress {
            batches,
            rows: rows_done,
            completed: completed == 1,
        };
        Ok(RestoreProgress {
            batches,
            rows: rows_done,
            completed: completed == 1,
        })
    }

    fn check(&self, rows: &[Vec<Option<String>>]) -> Result<(), Error> {
        if rows.is_empty() || rows.len() > 1000 {
            return Err(bad());
        }
        let mut total = 0usize;
        for row in rows {
            if row.len() != self.spec.plan.columns.len() {
                return Err(bad());
            }
            let size = row.iter().flatten().map(String::len).sum::<usize>();
            total = total.saturating_add(size);
            if size > 65536
                || total > 32 * 1024 * 1024
                || row
                    .iter()
                    .zip(&self.spec.plan.columns)
                    .any(|(v, c)| v.is_none() && !c.nullable)
            {
                return Err(bad());
            }
        }
        Ok(())
    }

    fn keys(&self, rows: &[Vec<Option<String>>]) -> Result<Vec<i64>, Error> {
        let index = self
            .spec
            .plan
            .columns
            .iter()
            .position(|c| c.name == self.spec.plan.primary_key)
            .ok_or_else(bad)?;
        let kind = key_type(&self.spec.plan)?;
        rows.iter()
            .map(|r| oracle_types::cursor(kind, r[index].as_deref().ok_or_else(bad)?))
            .collect()
    }

    pub fn validate(&mut self, rows_expected: &[Vec<Option<String>>]) -> Result<(), Error> {
        if !self.in_transaction {
            return Err(bad());
        }
        self.check(rows_expected)?;
        let keys = self.keys(rows_expected)?;
        let k = q(&self.spec.plan.primary_key);
        let mut actual = Vec::new();
        for chunk in keys.chunks(MAX_BINDS) {
            let placeholders = (1..=chunk.len())
                .map(|i| format!(":{i}"))
                .collect::<Vec<_>>()
                .join(",");
            let refs = chunk.iter().map(|v| v as &dyn ToSql).collect::<Vec<_>>();
            for row in self.conn.rows(
                &format!(
                    "SELECT {} FROM {} WHERE {k} IN ({placeholders}) AND ({})<={ROW_BYTES} ORDER BY {k}",
                    select_list(&self.spec.plan.columns)?,
                    self.target,
                    size_expr(&self.spec.plan.columns),
                ),
                &refs,
            )? {
                actual.push(oracle::encode(&row, &self.spec.plan.columns)?);
            }
        }
        let mut indexed = keys
            .into_iter()
            .zip(rows_expected.iter().cloned())
            .collect::<Vec<_>>();
        indexed.sort_by_key(|(k, _)| *k);
        if actual != indexed.into_iter().map(|(_, r)| r).collect::<Vec<_>>() {
            return Err(Error::Archive("Oracle restore values differ from archive"));
        }
        Ok(())
    }

    /// One bind value for an archived cell, by column family.
    fn bind(&self, value: &str, family: Family, kind: &str) -> Result<Box<dyn ToSql>, Error> {
        Ok(match family {
            Family::Raw | Family::Blob if value.len() / 2 > MAX_INLINE => {
                let mut lob =
                    oracle::blocking(|| Blob::new(&self.conn.inner)).map_err(oracle::err)?;
                lob.write_all(&oracle::unhex(value)?).map_err(|_| bad())?;
                Box::new(lob)
            }
            Family::Raw | Family::Blob => Box::new(oracle::unhex(value)?),
            Family::Lob if value.len() > MAX_INLINE => {
                if kind.ends_with("NCLOB") {
                    let mut lob =
                        oracle::blocking(|| Nclob::new(&self.conn.inner)).map_err(oracle::err)?;
                    lob.write_all(value.as_bytes()).map_err(|_| bad())?;
                    Box::new(lob)
                } else {
                    let mut lob =
                        oracle::blocking(|| Clob::new(&self.conn.inner)).map_err(oracle::err)?;
                    lob.write_all(value.as_bytes()).map_err(|_| bad())?;
                    Box::new(lob)
                }
            }
            _ => Box::new(value.to_owned()),
        })
    }

    pub fn apply(&mut self, sequence: i64, rows_new: &[Vec<Option<String>>]) -> Result<(), Error> {
        if !self.in_transaction
            || self.spec.validate_only
            || self.saved.completed
            || sequence != self.saved.batches + 1
            || sequence > self.spec.objects_created
        {
            return Err(bad());
        }
        self.check(rows_new)?;
        let keys = self.keys(rows_new)?;
        if keys.windows(2).any(|w| w[0] >= w[1]) {
            return Err(bad());
        }
        let columns = &self.spec.plan.columns;
        let families = columns
            .iter()
            .map(|c| oracle_types::family(&c.postgres_type).ok_or_else(bad))
            .collect::<Result<Vec<_>, _>>()?;
        let names = columns
            .iter()
            .map(|c| q(&c.name))
            .collect::<Vec<_>>()
            .join(",");
        let per_statement = (MAX_BINDS / columns.len().max(1)).clamp(1, 1000);
        for chunk in rows_new.chunks(per_statement) {
            let mut binds: Vec<Box<dyn ToSql>> = Vec::new();
            let mut intos = Vec::new();
            for row in chunk {
                let mut values = Vec::new();
                for ((value, column), family) in row.iter().zip(columns).zip(&families) {
                    match value {
                        None => values.push("NULL".to_owned()),
                        Some(v) => {
                            binds.push(self.bind(v, *family, &column.postgres_type)?);
                            values.push(write_expr(column, &format!(":p{}", binds.len()))?);
                        }
                    }
                }
                intos.push(format!(
                    "INTO {} ({names}) VALUES ({})",
                    self.target,
                    values.join(",")
                ));
            }
            let names = (1..=binds.len())
                .map(|i| format!("p{i}"))
                .collect::<Vec<_>>();
            let refs = names
                .iter()
                .zip(&binds)
                .map(|(n, b)| (n.as_str(), b.as_ref()))
                .collect::<Vec<_>>();
            let inserted = self.conn.execute_named(
                &format!("INSERT ALL {} SELECT 1 FROM dual", intos.join(" ")),
                &refs,
            )?;
            if inserted != chunk.len() as u64 {
                return Err(bad());
            }
        }
        let count = self
            .saved
            .rows
            .checked_add(rows_new.len() as i64)
            .ok_or_else(bad)?;
        if count > self.spec.rows_processed {
            return Err(bad());
        }
        // Read back before committing: rejects silent coercion, truncation or character-set loss.
        self.validate(rows_new)?;
        let updated = self.conn.execute(
            &format!(
                "UPDATE {} SET batches=:1,row_count=:2 WHERE id=1",
                self.journal
            ),
            &[&sequence, &count],
        )?;
        if updated != 1 {
            return Err(bad());
        }
        self.conn.commit()?;
        self.in_transaction = false;
        Ok(())
    }

    pub fn finish(&mut self, completed: bool) -> Result<(), Error> {
        if !self.in_transaction {
            return Err(bad());
        }
        if completed
            && (self.saved.batches != self.spec.objects_created
                || self.saved.rows != self.spec.rows_processed)
        {
            return Err(bad());
        }
        if !self.spec.validate_only && completed {
            self.conn.execute(
                &format!("UPDATE {} SET completed=1 WHERE id=1", self.journal),
                &[],
            )?;
        }
        self.conn.commit()?;
        self.in_transaction = false;
        Ok(())
    }
}

fn not_owned() -> Error {
    Error::Archive("Oracle target or journal already exists and is not owned by this archive")
}
