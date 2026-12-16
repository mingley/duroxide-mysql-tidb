//! Connection pool, schema, and runtime tuning configuration for [`crate::MysqlProvider`].

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use sqlx::mysql::MySqlConnectOptions;

use crate::error::InitError;

/// Default maximum connections in the provider's `MySqlPool`.
pub const DEFAULT_MAX_CONNECTIONS: u32 = 16;

/// Default candidate window fetched before attempting a compare-and-set claim.
pub const DEFAULT_CANDIDATE_BATCH_SIZE: u32 = 8;

pub(crate) fn candidate_batch_size(size: u32) -> u32 {
    size.clamp(1, 64)
}

/// Configuration for constructing a [`crate::MysqlProvider`].
///
/// Works identically against MySQL 8.0+ and TiDB endpoints.
#[derive(Clone)]
pub struct MysqlProviderConfig {
    pub(crate) connect_options: MySqlConnectOptions,
    pub(crate) max_connections: u32,
    pub(crate) min_connections: u32,
    pub(crate) acquire_timeout: Duration,
    pub(crate) idle_timeout: Option<Duration>,
    pub(crate) max_lifetime: Option<Duration>,
    pub(crate) test_before_acquire: bool,
    pub(crate) table_prefix: String,
    pub(crate) auto_migrate: bool,
    pub(crate) set_read_committed: bool,
    pub(crate) candidate_batch_size: u32,
}

impl fmt::Debug for MysqlProviderConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Connection options may contain credentials. Only log tuning parameters.
        f.debug_struct("MysqlProviderConfig")
            .field("max_connections", &self.max_connections)
            .field("min_connections", &self.min_connections)
            .field("acquire_timeout", &self.acquire_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("max_lifetime", &self.max_lifetime)
            .field("test_before_acquire", &self.test_before_acquire)
            .field("auto_migrate", &self.auto_migrate)
            .field("set_read_committed", &self.set_read_committed)
            .field("candidate_batch_size", &self.candidate_batch_size)
            .finish_non_exhaustive()
    }
}

impl MysqlProviderConfig {
    /// Creates a configuration from a `mysql://` connection URL.
    ///
    /// If `DUROXIDE_MYSQL_POOL_MAX` is set in the environment to a positive integer,
    /// it overrides the default `max_connections` (`16`).
    ///
    /// # Errors
    ///
    /// Returns [`InitError::Database`] if `database_url` cannot be parsed as MySQL connection options.
    pub fn from_url(database_url: &str) -> Result<Self, InitError> {
        let opts = MySqlConnectOptions::from_str(database_url)?;
        Ok(Self::from_connect_options(opts))
    }

    /// Creates a configuration from pre-built [`MySqlConnectOptions`] (useful for custom TLS / mTLS).
    #[must_use]
    pub fn from_connect_options(connect_options: MySqlConnectOptions) -> Self {
        let env_max = std::env::var("DUROXIDE_MYSQL_POOL_MAX")
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|&n| n > 0);

        Self {
            connect_options,
            max_connections: env_max.unwrap_or(DEFAULT_MAX_CONNECTIONS),
            min_connections: 0,
            acquire_timeout: Duration::from_secs(15),
            idle_timeout: Some(Duration::from_secs(300)),
            max_lifetime: Some(Duration::from_secs(1800)),
            test_before_acquire: true,
            table_prefix: String::new(),
            auto_migrate: true,
            set_read_committed: true,
            candidate_batch_size: DEFAULT_CANDIDATE_BATCH_SIZE,
        }
    }

    /// Sets the maximum number of connections in the pool (must be >= 1).
    #[must_use]
    pub fn max_connections(mut self, max_connections: u32) -> Self {
        self.max_connections = max_connections.max(1);
        self
    }

    /// Sets the minimum number of idle connections maintained by the pool.
    #[must_use]
    pub fn min_connections(mut self, min_connections: u32) -> Self {
        self.min_connections = min_connections;
        self
    }

    /// Sets the pool connection acquisition timeout.
    #[must_use]
    pub fn acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    /// Sets the idle connection timeout (`None` disables idle eviction).
    #[must_use]
    pub fn idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Sets the maximum connection lifetime (`None` disables lifetime recycling).
    #[must_use]
    pub fn max_lifetime(mut self, lifetime: Option<Duration>) -> Self {
        self.max_lifetime = lifetime;
        self
    }

    /// Controls whether pooled connections are pinged before checkout (defaults to `true`).
    #[must_use]
    pub fn test_before_acquire(mut self, enabled: bool) -> Self {
        self.test_before_acquire = enabled;
        self
    }

    /// Sets an optional table-name prefix (for example `"duroxide_"` or `"app1_"`).
    ///
    /// Useful for multi-tenant isolation within a single MySQL/TiDB logical database.
    /// Only ASCII alphanumeric characters and `_` are allowed, up to 32 characters.
    #[must_use]
    pub fn table_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.table_prefix = prefix.into();
        self
    }

    /// Controls whether `CREATE TABLE IF NOT EXISTS` DDL runs automatically at startup.
    ///
    /// Defaults to `true`. Set to `false` in production environments where schema DDL
    /// is applied out-of-band via an external migration pipeline (see [`crate::schema_ddl`]).
    #[must_use]
    pub fn auto_migrate(mut self, enabled: bool) -> Self {
        self.auto_migrate = enabled;
        self
    }

    /// Controls whether pooled sessions execute `SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED`.
    ///
    /// Defaults to `true`, which reduces InnoDB gap-lock contention on queue tables and matches
    /// TiDB's pessimistic transaction semantics cleanly.
    #[must_use]
    pub fn read_committed_isolation(mut self, enabled: bool) -> Self {
        self.set_read_committed = enabled;
        self
    }

    /// Sets how many candidate queue items are inspected per poll before returning `None`
    /// under contention (defaults to `8`).
    #[must_use]
    pub fn candidate_batch_size(mut self, size: u32) -> Self {
        self.candidate_batch_size = candidate_batch_size(size);
        self
    }

    /// Returns the configured table prefix.
    #[must_use]
    pub fn get_table_prefix(&self) -> &str {
        &self.table_prefix
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_omits_connection_details() -> Result<(), InitError> {
        let config = MysqlProviderConfig::from_url("mysql://demo:secret@private.example/test")?;
        for output in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(output.contains("max_connections"));
            assert!(!output.contains("secret"));
            assert!(!output.contains("private.example"));
            assert!(!output.contains("connect_options"));
        }
        Ok(())
    }
}
