//! Exact FK tuples streamed from verified parent archives. Only session temporary
//! tables are written; they live as long as the supervised scan connection.
use crate::{
    archive::SqlserverArchive,
    sqlserver::{self, bad, q, table, write_expr},
};
use coldctl_core::{
    archive::{batch::ArchiveColumn, planner::ArchivePlan},
    error::Error,
    source::sqlserver_types,
};
use tiberius::ToSql;

pub struct Selection {
    contract: String,
    tables: Vec<String>,
    columns: Vec<Vec<ArchiveColumn>>,
    expected: Vec<i64>,
    received: Vec<i64>,
    ready: bool,
}

/// SQL Server allows 2100 parameters per request and 1000 rows per VALUES list.
const PARAMETERS: usize = 2000;

impl SqlserverArchive {
    pub async fn selection_begin(&mut self, plan: &ArchivePlan) -> Result<(), Error> {
        if self.selection.is_some()
            || plan.parent_selection.is_empty()
            || plan.parent_selection.len() > 64
        {
            return Err(bad());
        }
        self.validate_resume(plan).await?;
        let visible = sqlserver::relationships(self.conn()).await?;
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
            let name = format!("#coldctl_sel_{i}");
            // Text keeps its column (and collation); other types go through CONVERT so
            // an IDENTITY property is not copied into the temporary table.
            let select = columns
                .iter()
                .enumerate()
                .map(|(n, c)| {
                    let (ty, _, family) = sqlserver_types::parts(&c.postgres_type)?;
                    Ok(if family == sqlserver_types::Family::Text {
                        format!("{} AS k{n}", q(&c.name))
                    } else {
                        format!("CONVERT({ty},{}) AS k{n}", q(&c.name))
                    })
                })
                .collect::<Result<Vec<_>, Error>>()?
                .join(",");
            let keys = (0..columns.len())
                .map(|n| format!("k{n}"))
                .collect::<Vec<_>>()
                .join(",");
            // SELECT INTO keeps each child column's exact type and collation, so the
            // EXISTS join compares like with like. A batch, not sp_executesql, so the
            // temporary table outlives the statement.
            sqlserver::batch(
                self.conn(),
                &format!(
                    "SELECT TOP (0) {select} INTO {name} FROM {target}; \
                     CREATE NONCLUSTERED INDEX k ON {name} ({keys})"
                ),
            )
            .await?;
            state.tables.push(name);
            state.columns.push(columns);
            state.expected.push(parent.rows);
            state.received.push(0);
        }
        self.selection = Some(state);
        Ok(())
    }

    pub async fn selection_rows(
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
        let per_insert = (PARAMETERS / columns.len()).clamp(1, 1000);
        let names = (0..columns.len())
            .map(|n| format!("k{n}"))
            .collect::<Vec<_>>()
            .join(",");
        for chunk in tuples.chunks(per_insert) {
            let mut values = Vec::with_capacity(chunk.len());
            for (r, _) in chunk.iter().enumerate() {
                let tuple = columns
                    .iter()
                    .enumerate()
                    .map(|(c, column)| {
                        write_expr(column, &format!("@P{}", r * columns.len() + c + 1))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                values.push(format!("({})", tuple.join(",")));
            }
            let params = chunk
                .iter()
                .flatten()
                .map(|v| v as &dyn ToSql)
                .collect::<Vec<_>>();
            sqlserver::execute(
                self.conn(),
                &format!("INSERT INTO {name} ({names}) VALUES {}", values.join(",")),
                &params,
            )
            .await?;
        }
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
                    .map(|(i, c)| format!("s.k{i}={outer}.{}", q(c)))
                    .collect::<Vec<_>>()
                    .join(" AND ");
                format!("EXISTS (SELECT 1 FROM {temp} s WHERE {condition})")
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        Ok(format!("({predicates})"))
    }
}
