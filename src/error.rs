//! Error types and MySQL / TiDB SQLSTATE + vendor error code classification.

use duroxide::providers::ProviderError;
use thiserror::Error;

/// Errors returned while configuring, connecting, or initializing [`crate::MysqlProvider`].
#[derive(Debug, Error)]
pub enum InitError {
    /// Invalid configuration parameter (for example, an unsafe table prefix).
    #[error("invalid provider configuration: {0}")]
    InvalidConfig(String),

    /// Underlying `sqlx` connection, pool, or DDL error.
    #[error("database initialization failed: {0}")]
    Database(#[from] sqlx::Error),
}

/// Classification of a MySQL or TiDB error into Duroxide's retryable vs. permanent model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlErrorClass {
    /// Transient infrastructure/concurrency error; safe for the runtime to retry.
    Retryable,
    /// Permanent constraint, schema, or protocol error; retrying will not succeed.
    Permanent,
}

/// Classifies a MySQL/TiDB SQLSTATE and optional vendor error number.
///
/// Handles standard MySQL 8.0+ InnoDB error codes as well as TiDB-specific
/// distributed transaction and schema-lease error codes.
pub fn classify_mysql_code(
    sqlstate: Option<&str>,
    vendor_code: Option<u16>,
    message: &str,
) -> SqlErrorClass {
    if is_failover_mysql_code(sqlstate, vendor_code, message)
        || is_tx_abort_mysql_code(sqlstate, vendor_code, message)
    {
        return SqlErrorClass::Retryable;
    }

    if let Some(1048 | 1054 | 1062 | 1064 | 1146 | 1406 | 8004) = vendor_code {
        // Permanent constraint / syntax / schema / oversized-transaction errors:
        // 1048: ER_BAD_NULL_ERROR, 1054: ER_BAD_FIELD_ERROR, 1062: ER_DUP_ENTRY,
        // 1064: ER_PARSE_ERROR, 1146: ER_NO_SUCH_TABLE, 1406: ER_DATA_TOO_LONG,
        // 8004: TiDB ErrTxnTooLarge
        return SqlErrorClass::Permanent;
    }

    if let Some(state) = sqlstate {
        match state {
            // 23000 / 23505: Integrity constraint violation (duplicate event/instance)
            // 22xxx: Data exception
            // 42xxx: Syntax error or access rule violation
            // 28xxx: Invalid authorization specification
            s if s.starts_with("23")
                || s.starts_with("22")
                || s.starts_with("42")
                || s.starts_with("28") =>
            {
                return SqlErrorClass::Permanent;
            }
            _ => {}
        }
    }

    if is_transient_tidb_message(message) || is_transient_transport_message(message) {
        return SqlErrorClass::Retryable;
    }

    SqlErrorClass::Permanent
}

/// Returns `true` if a MySQL/TiDB code indicates a dying host, connection drop, or read-only
/// failover target where trying another backend pool is warranted.
fn is_failover_mysql_code(sqlstate: Option<&str>, vendor_code: Option<u16>, message: &str) -> bool {
    if let Some(code) = vendor_code {
        match code {
            // 1053: ER_SERVER_SHUTDOWN
            // 1077: ER_NORMAL_SHUTDOWN
            // 1158..=1161: network packet read/write errors
            // 1836: ER_READ_ONLY_MODE (replica / demoted primary during failover)
            // 1927: ER_CONNECTION_KILLED
            // 2002..=2006, 2013: connection lost / server gone away
            // 4031: ER_CLIENT_INTERACTION_TIMEOUT
            1053 | 1077 | 1158..=1161 | 1836 | 1927 | 2002..=2006 | 2013 | 4031 => return true,
            // 1290: ER_OPTION_PREVENTS_STATEMENT (transient only when caused by read-only failover)
            1290 => {
                let lower = message.to_ascii_lowercase();
                if lower.contains("read-only") || lower.contains("read_only") {
                    return true;
                }
            }
            _ => {}
        }
    }

    sqlstate.is_some_and(|s| s.starts_with("08"))
}

/// Returns `true` if a MySQL/TiDB code indicates a server-aborted concurrency conflict, timeout,
/// or cluster-transient condition where the database explicitly rejected/rolled back the operation.
fn is_tx_abort_mysql_code(sqlstate: Option<&str>, vendor_code: Option<u16>, message: &str) -> bool {
    if let Some(code) = vendor_code {
        match code {
            // MySQL / TiDB transient concurrency, connection-cap, and timeout errors:
            // 1040: ER_CON_COUNT_ERROR (too many connections)
            // 1203: ER_TOO_MANY_USER_CONNECTIONS
            // 1205: ER_LOCK_WAIT_TIMEOUT
            // 1213: ER_LOCK_DEADLOCK
            // 1226: ER_USER_LIMIT_REACHED
            // 1317: ER_QUERY_INTERRUPTED
            // 3024: ER_QUERY_TIMEOUT (max_execution_time exceeded)
            // 3101: group replication / storage transient rollback
            1040 | 1203 | 1205 | 1213 | 1226 | 1317 | 3024 | 3101 => return true,
            // TiDB-specific transient transaction & schema-lease codes (pingcap/tidb pkg/errno):
            // 8002: ErrForUpdateCantRetry
            // 8005: ErrWriteConflictInTiDB
            // 8022: ErrTxnRetryable
            // 8027: ErrInfoSchemaExpired
            // 8028: ErrInfoSchemaChanged
            // 9001..=9008: PD timeout, TiKV timeout/busy, resolve lock, region unavailable, GC abort,
            //              WriteConflict (9007), TiKV store limit (9008)
            // 9010: ErrTiKVStaleCommand
            // 9011: ErrTiKVMaxTimestampNotSynced
            // 9015: ErrSharedLockLost
            8002 | 8005 | 8022 | 8027 | 8028 | 9001..=9008 | 9010 | 9011 | 9015 => return true,
            // TiDB 1105 (ER_UNKNOWN_ERROR) is used for transient TiKV/region backoff errors
            1105 if is_transient_tidb_message(message) => return true,
            _ => {}
        }
    }

    matches!(sqlstate, Some("40001" | "40P01"))
}

fn is_transient_tidb_message(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("write conflict")
        || lower.contains("try again later")
        || lower.contains("region is unavailable")
        || lower.contains("information schema is changed")
        || lower.contains("deadlock")
        || lower.contains("lock wait timeout")
        || lower.contains("server is busy")
        || lower.contains("pd server timeout")
        || lower.contains("epoch not match")
        || lower.contains("backoff")
        || lower.contains("session was killed")
}

fn is_transient_transport_message(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("server has gone away")
        || lower.contains("connection reset")
        || lower.contains("unexpected eof")
        || lower.contains("broken pipe")
        || lower.contains("connection is closed")
        || lower.contains("connection closed")
        || lower.contains("failed to fill whole buffer")
}

/// SQLSTATE 23000 also covers NOT NULL and foreign-key violations.
pub(crate) fn is_duplicate_key_error(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .is_some_and(|error| error.is_unique_violation())
}

/// Returns `true` if `err` indicates a pool, connection, or dying-host failure where resolving
/// another pool from a multi-host [`crate::PoolResolver`] can recover immediately.
pub(crate) fn is_pool_failover_error(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_) => true,
        sqlx::Error::Protocol(msg) => is_transient_transport_message(msg),
        sqlx::Error::Database(db_err) => {
            let state = db_err.code();
            let vendor = db_err
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .map(|e| e.number());
            is_failover_mysql_code(state.as_deref(), vendor, db_err.message())
                || is_transient_transport_message(db_err.message())
        }
        _ => false,
    }
}

/// Returns `true` if `err` is a pool/acquire error guaranteed to have occurred before any SQL was
/// transmitted to the server (always safe to fail over to another pool, even for non-idempotent writes).
pub(crate) fn is_pre_dispatch_pool_error(err: &sqlx::Error) -> bool {
    matches!(err, sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed)
}

/// Returns `true` if `err` indicates an established idle/pooled connection was severed by the
/// server or proxy (safe to retry once even against the same pool, since `sqlx` discards the
/// broken socket and checks out a fresh connection).
pub(crate) fn is_dropped_connection_error(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Io(io_err) => matches!(
            io_err.kind(),
            std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::ConnectionAborted
        ),
        sqlx::Error::Protocol(msg) => is_transient_transport_message(msg),
        sqlx::Error::Database(db_err) => {
            let vendor = db_err
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .map(|e| e.number());
            matches!(
                vendor,
                Some(1053 | 1077 | 1158..=1161 | 1927 | 2006 | 2013 | 4031)
            )
        }
        _ => false,
    }
}

/// Returns `true` if `err` is a server-aborted transaction conflict or transient cluster rejection
/// where the database guarantees the statement/transaction did not commit.
pub(crate) fn is_tx_abort_conflict(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(db_err) => {
            let state = db_err.code();
            let vendor = db_err
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .map(|e| e.number());
            is_tx_abort_mysql_code(state.as_deref(), vendor, db_err.message())
        }
        _ => false,
    }
}

/// Returns `true` if `err` is a row-level lock or write contention conflict on a single queue
/// candidate (safe to skip to the next candidate instead of failing the poll).
pub(crate) fn is_candidate_contention(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(db_err) => {
            let state = db_err.code();
            let vendor = db_err
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .map(|e| e.number());
            matches!(vendor, Some(1205 | 1213 | 8002 | 8005 | 9007))
                || matches!(state.as_deref(), Some("40001" | "40P01"))
        }
        _ => false,
    }
}

pub(crate) fn sqlx_error_class(err: &sqlx::Error) -> SqlErrorClass {
    match err {
        sqlx::Error::Io(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => SqlErrorClass::Retryable,
        sqlx::Error::Protocol(msg) => {
            if is_transient_transport_message(msg) {
                SqlErrorClass::Retryable
            } else {
                SqlErrorClass::Permanent
            }
        }
        sqlx::Error::Tls(_)
        | sqlx::Error::Configuration(_)
        | sqlx::Error::ColumnNotFound(_)
        | sqlx::Error::ColumnDecode { .. }
        | sqlx::Error::Decode(_)
        | sqlx::Error::TypeNotFound { .. }
        | sqlx::Error::RowNotFound => SqlErrorClass::Permanent,
        sqlx::Error::Database(db_err) => {
            let state = db_err.code();
            let vendor = db_err
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .map(|e| e.number());
            classify_mysql_code(state.as_deref(), vendor, db_err.message())
        }
        other => {
            let msg = other.to_string();
            classify_mysql_code(None, None, &msg)
        }
    }
}

/// Converts a `sqlx::Error` into Duroxide's [`ProviderError`] with accurate `retryable` metadata.
pub(crate) fn sqlx_to_provider_error(operation: &str, err: sqlx::Error) -> ProviderError {
    let class = sqlx_error_class(&err);
    let msg = err.to_string();
    match class {
        SqlErrorClass::Retryable => ProviderError::retryable(operation, msg),
        SqlErrorClass::Permanent => ProviderError::permanent(operation, msg),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_mysql_and_tidb_codes() {
        for (state, code, msg) in [
            (Some("40001"), Some(1213), "Deadlock found"),
            (Some("HY000"), Some(1205), "Lock wait timeout exceeded"),
            (Some("08S01"), Some(1053), "Server shutdown in progress"),
            (Some("HY000"), Some(1203), "Too many user connections"),
            (Some("HY000"), Some(1317), "Query execution was interrupted"),
            (Some("HY000"), Some(1836), "Running in read-only mode"),
            (
                Some("HY000"),
                Some(1290),
                "The MySQL server is running with the --read-only option",
            ),
            (Some("70100"), Some(1927), "Connection was killed"),
            (Some("HY000"), Some(3024), "Query execution timeout"),
            (Some("HY000"), Some(4031), "Client interaction timeout"),
            (Some("HY000"), Some(8002), "For update can't retry"),
            (Some("HY000"), Some(8005), "Write conflict in TiDB"),
            (Some("HY000"), Some(8022), "Transaction is retryable"),
            (Some("HY000"), Some(8028), "Information schema is changed"),
            (Some("HY000"), Some(9007), "Write conflict, txnStartTS=123"),
            (Some("HY000"), Some(9008), "TiKV store limit reached"),
            (Some("HY000"), Some(9010), "TiKV stale command"),
            (Some("HY000"), Some(9011), "Max timestamp not synced"),
            (Some("HY000"), Some(9015), "Shared lock lost"),
            (
                Some("HY000"),
                Some(1105),
                "region is unavailable, try again later",
            ),
            (Some("HY000"), Some(1105), "TiKV server is busy"),
        ] {
            assert_eq!(
                classify_mysql_code(state, code, msg),
                SqlErrorClass::Retryable,
                "expected Retryable for ({state:?}, {code:?}, {msg:?})"
            );
        }

        for (state, code, msg) in [
            (
                Some("23000"),
                Some(1062),
                "Duplicate entry 'x' for key 'PRIMARY'",
            ),
            (Some("28000"), Some(1045), "Access denied for user"),
            (Some("42S02"), Some(1146), "Table doesn't exist"),
            (Some("HY000"), Some(8004), "Transaction is too large"),
            (
                Some("HY000"),
                Some(1290),
                "The MySQL server is running with the --secure-file-priv option",
            ),
            (Some("HY000"), Some(9009), "Prometheus address is not set"),
        ] {
            assert_eq!(
                classify_mysql_code(state, code, msg),
                SqlErrorClass::Permanent,
                "expected Permanent for ({state:?}, {code:?}, {msg:?})"
            );
        }

        assert_eq!(
            sqlx_error_class(&sqlx::Error::Protocol(
                "unexpected EOF while reading packet".into()
            )),
            SqlErrorClass::Retryable
        );
        assert_eq!(
            sqlx_error_class(&sqlx::Error::Protocol("unknown column type 0xff".into())),
            SqlErrorClass::Permanent
        );
    }
}
