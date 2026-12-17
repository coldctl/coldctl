//! Exact FK tuples streamed from verified parent archives into Oracle private
//! temporary tables. They live only as long as the supervised scan session, are
//! created without committing anything, and need the CREATE TABLE privilege.
use crate::{
    archive::OracleArchive,
    oracle::{self, bad, q, table, write_expr},
};
use ::oracle::sql_type::ToSql;
use coldctl_core::{
    archive::{batch::ArchiveColumn, planner::ArchivePlan},
    error::Error,
};

pub struct Selection {
    contract: String,
    tables: Vec<String>,
    columns: Vec<Vec<ArchiveColumn>>,
    expected: Vec<i64>,
    received: Vec<i64>,
    ready: bool,
}

/// Bind values per INSERT ALL statement.
const BINDS: usize = 1000;

pub const PRIVILEGE: &str = "Oracle child selection permission missing: the CREATE TABLE privilege is needed for session-private temporary tables; nothing permanent is created";

impl OracleArchive {
    pub fn selection_begin(&mut self, plan: &ArchivePlan) -> Result<(), Error> {
        if self.selection.is_some()
            || plan.parent_selection.is_empty()
            || plan.parent_selection.len() > 64
        {
            return Err(bad());
        }
        self.validate_resume(plan)?;
        let visible = oracle::relationships(self.conn())?;
        let schema = &plan.policy.config.schema;
        let child = &plan.policy.config.table;
        let target = table(schema, child);
        let mut state = Selection {
            contract: serde_json::to_string(&plan.parent_selection).map_err(|_| bad())?,
            tables: vec![],
            columns: vec![],
            expected: vec![],
            received: vec![],
            ready: false,
        };
        for (i, parent) in plan.parent_selection.iter().enumerate() {
            let fk = &parent.relationship;
            if fk.child_schema != *schema
                || fk.child_table != *child
                || fk.child_columns.is_empty()
                || fk.child_columns.len() > 16
                || fk.child_columns.len() != fk.parent_columns.len()
                || parent.rows < 0
                || !visible.foreign_keys.contains(fk)
            {
                return Err(Error::Archive(
                    "parent selection relationship changed or is not visible",
                ));
            }
            let columns = fk
                .child_columns
                .iter()
                .map(|n| {
                    plan.columns
                        .iter()
                        .find(|c| &c.name == n)
                        .cloned()
                        .ok_or_else(bad)
                })
                .collect::<Result<Vec<_>, _>>()?;
            // Default PRIVATE_TEMP_TABLE_PREFIX. CTAS copies each column's exact type
            // but never an identity property or constraint.
            let name = format!("ORA$PTT_COLDCTL_SEL_{i}");
            let select = columns
                .iter()
                .enumerate()
                .map(|(n, c)| format!("{} AS K{n}", q(&c.name)))
                .collect::<Vec<_>>()
                .join(",");
            self.conn()
                .execute(
                    &format!(
                        "CREATE PRIVATE TEMPORARY TABLE {name} ON COMMIT PRESERVE DEFINITION AS \
                         SELECT {select} FROM {target} WHERE 1=0"
                    ),
                    &[],
                )
                .map_err(|e| match e {
                    Error::Archive("Oracle permission denied") => Error::Archive(PRIVILEGE),
                    other => other,
                })?;
            state.tables.push(name);
            state.columns.push(columns);
            state.expected.push(parent.rows);
            state.received.push(0);
        }
        self.selection = Some(state);
        Ok(())
    }

    pub fn selection_rows(
        &mut self,
        index: usize,
        rows: Vec<Vec<Option<String>>>,
    ) -> Result<(), Error> {
        let state = self.selection.as_ref().ok_or_else(bad)?;
        if state.ready || index >= state.tables.len() || rows.is_empty() || rows.len() > 400 {
            return Err(bad());
        }
        if state.received[index] + rows.len() as i64 > state.expected[index] {
            return Err(bad());
        }
        let columns = state.columns[index].clone();
        let name = state.tables[index].clone();
        let mut tuples = Vec::new();
        for row in &rows {
            if row.len() != columns.len()
                || row.iter().flatten().map(String::len).sum::<usize>() > 65536
            {
                return Err(bad());
            }
            // NULL FK tuples cannot reference a parent, including composite keys.
            if row.iter().any(Option::is_none) {
                continue;
            }
            tuples.push(row.iter().flatten().cloned().collect::<Vec<String>>());
        }
        let names = (0..columns.len())
            .map(|n| format!("K{n}"))
            .collect::<Vec<_>>()
            .join(",");
        for chunk in tuples.chunks((BINDS / columns.len()).clamp(1, 1000)) {
            let mut intos = Vec::with_capacity(chunk.len());
            let mut binds = Vec::new();
            for tuple in chunk {
                let mut values = Vec::new();
                for (value, column) in tuple.iter().zip(&columns) {
                    binds.push(value);
                    values.push(write_expr(column, &format!(":p{}", binds.len()))?);
                }
                intos.push(format!(
                    "INTO {name} ({names}) VALUES ({})",
                    values.join(",")
                ));
            }
            let labels = (1..=binds.len())
                .map(|i| format!("p{i}"))
                .collect::<Vec<_>>();
            let refs = labels
                .iter()
                .zip(&binds)
                .map(|(l, v)| (l.as_str(), *v as &dyn ToSql))
                .collect::<Vec<_>>();
            let inserted = self.conn().execute_named(
                &format!("INSERT ALL {} SELECT 1 FROM dual", intos.join(" ")),
                &refs,
            )?;
            if inserted != chunk.len() as u64 {
                return Err(bad());
            }
        }
        // Private temporary table rows survive COMMIT with ON COMMIT PRESERVE DEFINITION.
        self.conn().commit()?;
        let state = self.selection.as_mut().ok_or_else(bad)?;
        state.received[index] += rows.len() as i64;
        Ok(())
    }

    pub fn selection_finish(&mut self) -> Result<(), Error> {
        let state = self.selection.as_mut().ok_or_else(bad)?;
        if state.ready || state.expected != state.received {
            return Err(bad());
        }
        state.ready = true;
        Ok(())
    }

    /// The child predicate for a selected scan: rows referencing any archived parent.
    /// Archived parent values replace the age and equality filters.
    pub(crate) fn selection_predicate(&self, plan: &ArchivePlan) -> Result<String, Error> {
        let state = self.selection.as_ref().ok_or_else(bad)?;
        if !state.ready
            || state.contract != serde_json::to_string(&plan.parent_selection).map_err(|_| bad())?
        {
            return Err(bad());
        }
        let outer = table(&plan.policy.config.schema, &plan.policy.config.table);
        let predicates = state
            .tables
            .iter()
            .zip(&plan.parent_selection)
            .map(|(temp, parent)| {
                let condition = parent
                    .relationship
                    .child_columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| format!("s.K{i}={outer}.{}", q(c)))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                format!("EXISTS (SELECT 1 FROM {temp} s WHERE {condition})")
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        Ok(format!("({predicates})"))
    }
}
