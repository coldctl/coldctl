pub mod archive;
pub mod backup;
pub(crate) mod database;
pub mod deletion;
pub mod destinations;
mod installation;
mod migrations;

/// Applied schema version, for features that need a recent schema.
pub(crate) fn schema_version(conn: &rusqlite::Connection) -> Result<i64, crate::error::Error> {
    migrations::version(conn)
}
pub mod scheduler;
pub mod sources;

pub use database::{initialize, status};
pub use installation::{InitOutcome, Installation};
pub mod recurring;
pub mod recurring_groups;
