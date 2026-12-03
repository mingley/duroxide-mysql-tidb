//! Bounded multi-row INSERTs for orchestration turns.

use sqlx::query_builder::Separated;
use sqlx::{MySql, QueryBuilder, Transaction};

pub(crate) const MAX_BATCH_ROWS: usize = 200;

/// Limit both placeholders and encoded bytes. A large individual row is still sent alone,
/// just as it would be by a single-row INSERT.
pub(crate) struct InsertBatch {
    query: QueryBuilder<MySql>,
    rows: usize,
    bytes: usize,
    byte_limit: usize,
}

impl InsertBatch {
    pub(crate) fn new(insert: String, packet_limit: u64) -> Self {
        Self {
            query: QueryBuilder::new(insert),
            rows: 0,
            bytes: 0,
            // Leave room for the SQL prefix and packet headers. Bound client memory even
            // on servers configured with a very large max_allowed_packet.
            byte_limit: (packet_limit.min(1024 * 1024) as usize).saturating_sub(256),
        }
    }

    pub(crate) async fn push(
        &mut self,
        tx: &mut Transaction<'_, MySql>,
        string_bytes: usize,
        bind: impl FnOnce(Separated<'_, MySql, &'static str>),
    ) -> Result<(), sqlx::Error> {
        // Covers the fixed-width values, length prefixes, types, null bitmap and
        // placeholders for the largest of our row shapes (nine parameters).
        let row_bytes = string_bytes.saturating_add(128);
        if self.rows == MAX_BATCH_ROWS
            || (self.rows > 0 && self.bytes.saturating_add(row_bytes) > self.byte_limit)
        {
            self.flush(tx).await?;
        }

        if self.rows > 0 {
            self.query.push(", ");
        }
        self.query.push("(");
        bind(self.query.separated(", "));
        self.query.push(")");
        self.rows += 1;
        self.bytes = self.bytes.saturating_add(row_bytes);
        Ok(())
    }

    pub(crate) async fn flush(
        &mut self,
        tx: &mut Transaction<'_, MySql>,
    ) -> Result<(), sqlx::Error> {
        if self.rows > 0 {
            self.query.build().execute(&mut **tx).await?;
            self.query.reset();
            self.rows = 0;
            self.bytes = 0;
        }
        Ok(())
    }
}

/// Read from this transaction's connection since resolver-backed pools may change servers.
pub(crate) async fn packet_limit(
    tx: &mut Transaction<'_, MySql>,
    largest_batch: usize,
) -> Result<u64, sqlx::Error> {
    if largest_batch < 2 {
        return Ok(0);
    }
    sqlx::query_scalar("SELECT CAST(@@SESSION.max_allowed_packet AS UNSIGNED)")
        .fetch_one(&mut **tx)
        .await
}
