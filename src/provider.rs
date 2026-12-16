//! Core [`duroxide::providers::Provider`] implementation for MySQL 8.0+ and TiDB.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use duroxide::providers::{
    DispatcherCapabilityFilter, ExecutionMetadata, KvEntry, OrchestrationItem, Provider,
    ProviderAdmin, ProviderError, ScheduledActivityIdentifier, SemverRange, SessionFetchConfig,
    TagFilter, WorkItem,
};
use duroxide::{Event, EventKind, SystemStats};
use sqlx::mysql::{MySqlPool, MySqlPoolOptions};
use sqlx::{Executor, MySql, Row, Transaction};
use tracing::{debug, warn};

use crate::batch::{InsertBatch, MAX_BATCH_ROWS, packet_limit};
use crate::config::{DEFAULT_CANDIDATE_BATCH_SIZE, MysqlProviderConfig};
use crate::error::{
    InitError, is_candidate_contention, is_dropped_connection_error, is_duplicate_key_error,
    is_pool_failover_error, is_pre_dispatch_pool_error, is_tx_abort_conflict,
    sqlx_to_provider_error,
};
use crate::id::{next_seq_id, now_millis, offset_millis, timestamp_after};
use crate::schema::{SchemaNames, run_migrations};

const MAX_TX_RETRIES: usize = 4;
const MAX_POOL_FAILOVER_ATTEMPTS: usize = 3;
pub(crate) const MAX_IN_CLAUSE_ITEMS: usize = 500;

pub(crate) enum TxError {
    /// Failed before `tx.commit()` — MySQL/TiDB guarantees the transaction rolled back.
    BeforeCommit(sqlx::Error),
    /// Failed during `tx.commit()` — retry only on explicit server-aborted conflicts.
    Commit(sqlx::Error),
    /// Primary-key collision on a freshly generated queue sequence ID.
    QueueIdCollision(sqlx::Error),
    /// Non-SQL provider error returned directly to the caller without retrying.
    Provider(ProviderError),
}

enum StoredHistory {
    Events(Vec<Event>),
    Corrupt(String),
}

/// Resolves a live [`MySqlPool`] for each storage operation performed by [`MysqlProvider`].
///
/// Implement this trait—or pass a closure to [`MysqlProvider::from_pool_fn`]—when an external
/// connection manager owns DNS SRV discovery, proxy failover, or TLS/credential rotation across
/// multiple [`MySqlPool`] instances.
pub trait PoolResolver: Send + Sync + 'static {
    /// Returns a live [`MySqlPool`] to execute the next storage operation against.
    ///
    /// Returning `Err` surfaces as a retryable [`ProviderError`] so the Duroxide runtime backs off
    /// and retries once a healthy pool becomes available.
    fn resolve_pool(&self) -> Result<MySqlPool, String>;

    /// Returns whether subsequent calls to [`resolve_pool`](Self::resolve_pool) may yield a
    /// different pool (for example, round-robin across hosts or a freshly swapped pool).
    ///
    /// Defaults to `true` for custom resolvers and `false` for a static [`MySqlPool`].
    fn supports_failover(&self) -> bool {
        true
    }
}

impl PoolResolver for MySqlPool {
    fn resolve_pool(&self) -> Result<MySqlPool, String> {
        Ok(self.clone())
    }

    fn supports_failover(&self) -> bool {
        false
    }
}

/// Type-erased [`PoolResolver`] backed by a closure.
///
/// Created via [`FnPoolResolver::new`] or [`MysqlProvider::from_pool_fn`].
#[derive(Clone)]
pub struct FnPoolResolver {
    resolver: Arc<dyn Fn() -> Result<MySqlPool, String> + Send + Sync>,
}

impl FnPoolResolver {
    /// Wraps a `Fn() -> Result<MySqlPool, E>` closure as a [`PoolResolver`].
    pub fn new<F, E>(resolver: F) -> Self
    where
        F: Fn() -> Result<MySqlPool, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        Self {
            resolver: Arc::new(move || resolver().map_err(|err| err.to_string())),
        }
    }
}

impl fmt::Debug for FnPoolResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FnPoolResolver(..)")
    }
}

impl PoolResolver for FnPoolResolver {
    fn resolve_pool(&self) -> Result<MySqlPool, String> {
        (self.resolver)()
    }
}

/// MySQL 8.0+ and TiDB durable storage provider for [`duroxide`].
///
/// By default (`P = MySqlPool`), operations execute against a single `sqlx::MySqlPool`. For
/// deployments behind external pool managers (DNS SRV discovery, proxy rotation, or rotating
/// TLS/credentials), construct with [`MysqlProvider::from_pool_fn`] or
/// [`MysqlProvider::from_pool_resolver`] so every storage operation resolves a live pool.
#[derive(Debug, Clone)]
pub struct MysqlProvider<P = MySqlPool> {
    pub(crate) pool: P,
    pub(crate) tables: SchemaNames,
    pub(crate) candidate_batch_size: u32,
    orchestration_cursor: Arc<AtomicI64>,
}

impl MysqlProvider<MySqlPool> {
    /// Connects to a MySQL 8.0+ or TiDB database URL with default pool settings and runs
    /// `CREATE TABLE IF NOT EXISTS` schema initialization.
    ///
    /// # Errors
    ///
    /// Returns [`InitError`] if URL parsing, connection, or DDL execution fails.
    pub async fn new(database_url: &str) -> Result<Self, InitError> {
        let config = MysqlProviderConfig::from_url(database_url)?;
        Self::new_with_config(config).await
    }

    /// Connects with an optional table prefix for multi-tenant isolation in a shared database.
    ///
    /// # Errors
    ///
    /// Returns [`InitError`] if `table_prefix` is invalid, or if connection/DDL fails.
    pub async fn new_with_prefix(
        database_url: &str,
        table_prefix: &str,
    ) -> Result<Self, InitError> {
        let config = MysqlProviderConfig::from_url(database_url)?.table_prefix(table_prefix);
        Self::new_with_config(config).await
    }

    /// Constructs a provider from a customized [`MysqlProviderConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`InitError`] if `table_prefix` is invalid, pool initialization fails,
    /// or `auto_migrate` is enabled and DDL execution fails.
    pub async fn new_with_config(config: MysqlProviderConfig) -> Result<Self, InitError> {
        let tables = SchemaNames::new(&config.table_prefix)?;
        let set_rc = config.set_read_committed;

        let pool = MySqlPoolOptions::new()
            .max_connections(config.max_connections)
            .min_connections(config.min_connections)
            .acquire_timeout(config.acquire_timeout)
            .idle_timeout(config.idle_timeout)
            .max_lifetime(config.max_lifetime)
            .test_before_acquire(config.test_before_acquire)
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    if set_rc {
                        conn.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
                            .await?;
                    }
                    Ok(())
                })
            })
            .connect_with(config.connect_options)
            .await?;

        Self::from_resolver_internal(
            pool,
            tables,
            config.auto_migrate,
            config.candidate_batch_size,
        )
        .await
    }

    /// Wraps an existing [`MySqlPool`] with optional `table_prefix` and `auto_migrate`.
    ///
    /// # Errors
    ///
    /// Returns [`InitError`] if `table_prefix` is invalid or `auto_migrate` fails.
    pub async fn from_pool(
        pool: MySqlPool,
        table_prefix: &str,
        auto_migrate: bool,
    ) -> Result<Self, InitError> {
        Self::from_pool_resolver(pool, table_prefix, auto_migrate).await
    }

    /// Wraps a dynamic pool-selection closure so each storage operation resolves a live
    /// [`MySqlPool`] on demand instead of pinning a single startup pool.
    ///
    /// This avoids stale connections when an external connection manager rotates hosts via DNS SRV,
    /// drains proxies, or rebuilds pools for TLS/credential reloads.
    ///
    /// # Errors
    ///
    /// Returns [`InitError`] if `table_prefix` is invalid, or if `auto_migrate` is enabled and
    /// resolving a pool or running DDL fails.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use std::sync::Arc;
    /// use duroxide_mysql_tidb::{MySqlPool, MysqlProvider};
    ///
    /// # async fn example(get_pool: impl Fn() -> Result<MySqlPool, String> + Send + Sync + 'static)
    /// # -> Result<(), Box<dyn std::error::Error>> {
    /// let provider = Arc::new(
    ///     MysqlProvider::from_pool_fn(get_pool, "app_", false).await?,
    /// );
    /// # let _ = provider;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn from_pool_fn<F, E>(
        resolver: F,
        table_prefix: &str,
        auto_migrate: bool,
    ) -> Result<MysqlProvider<FnPoolResolver>, InitError>
    where
        F: Fn() -> Result<MySqlPool, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        MysqlProvider::from_pool_resolver(FnPoolResolver::new(resolver), table_prefix, auto_migrate)
            .await
    }

    /// Returns a reference to the underlying `sqlx::MySqlPool`.
    #[must_use]
    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    pub(crate) fn extract_orchestrator_instance(item: &WorkItem) -> Option<&str> {
        match item {
            WorkItem::StartOrchestration { instance, .. }
            | WorkItem::ActivityCompleted { instance, .. }
            | WorkItem::ActivityFailed { instance, .. }
            | WorkItem::TimerFired { instance, .. }
            | WorkItem::ExternalRaised { instance, .. }
            | WorkItem::QueueMessage { instance, .. }
            | WorkItem::CancelInstance { instance, .. }
            | WorkItem::ContinueAsNew { instance, .. } => Some(instance.as_str()),
            #[cfg(feature = "replay-version-test")]
            WorkItem::ExternalRaised2 { instance, .. } => Some(instance.as_str()),
            WorkItem::SubOrchCompleted {
                parent_instance, ..
            }
            | WorkItem::SubOrchFailed {
                parent_instance, ..
            } => Some(parent_instance.as_str()),
            WorkItem::ActivityExecute { .. } => None,
        }
    }
}

impl<P: PoolResolver> MysqlProvider<P> {
    /// Wraps a custom [`PoolResolver`] with optional `table_prefix` and `auto_migrate`.
    ///
    /// When `auto_migrate` is `true`, resolves a temporary pool once to run DDL migrations and
    /// drops it immediately without retaining it.
    ///
    /// # Errors
    ///
    /// Returns [`InitError`] if `table_prefix` is invalid, or if `auto_migrate` is enabled and
    /// resolving a pool or running DDL fails.
    pub async fn from_pool_resolver(
        resolver: P,
        table_prefix: &str,
        auto_migrate: bool,
    ) -> Result<Self, InitError> {
        let tables = SchemaNames::new(table_prefix)?;
        Self::from_resolver_internal(resolver, tables, auto_migrate, DEFAULT_CANDIDATE_BATCH_SIZE)
            .await
    }

    async fn from_resolver_internal(
        resolver: P,
        tables: SchemaNames,
        auto_migrate: bool,
        candidate_batch_size: u32,
    ) -> Result<Self, InitError> {
        if auto_migrate {
            let pool = resolver.resolve_pool().map_err(|err| {
                InitError::InvalidConfig(format!("failed to resolve pool for migrations: {err}"))
            })?;
            run_migrations(&pool, &tables.prefix).await?;
        }
        Ok(Self {
            pool: resolver,
            tables,
            candidate_batch_size,
            orchestration_cursor: Arc::new(AtomicI64::new(0)),
        })
    }

    /// Returns the table prefix used for all operations on this provider.
    #[must_use]
    pub fn table_prefix(&self) -> &str {
        &self.tables.prefix
    }

    /// Sets the maximum number of candidate queue entries to try per poll under contention.
    /// Applies to externally supplied pools and resolvers as well as provider-owned pools.
    /// Defaults to 8 and is clamped to the range 1 through 64.
    #[must_use]
    pub fn with_candidate_batch_size(mut self, size: u32) -> Self {
        self.candidate_batch_size = crate::config::candidate_batch_size(size);
        self
    }

    /// Resolves a live `sqlx::MySqlPool` from the configured [`PoolResolver`].
    ///
    /// # Errors
    ///
    /// Returns the resolver's error message if no live pool is currently available.
    pub fn resolve_pool(&self) -> Result<MySqlPool, String> {
        self.pool.resolve_pool()
    }

    /// Verifies database connectivity (`SELECT 1`), using [`PoolResolver`] failover if configured.
    ///
    /// # Errors
    ///
    /// Returns a [`ProviderError`] if no reachable backend answers the ping.
    pub async fn ping(&self) -> Result<(), ProviderError> {
        self.run_read("ping", |pool| async move {
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(&pool)
                .await
                .map(|_| ())
        })
        .await
    }

    pub(crate) fn acquire_pool(&self, operation: &str) -> Result<MySqlPool, ProviderError> {
        self.pool
            .resolve_pool()
            .map_err(|err| ProviderError::retryable(operation, err))
    }

    fn same_pool(a: &MySqlPool, b: &MySqlPool) -> bool {
        Arc::ptr_eq(&a.connect_options(), &b.connect_options())
    }

    /// Asks the [`PoolResolver`] for a different pool after a pool/host error.
    /// Returns `None` for static single-pool providers or when the resolver returns the same pool.
    fn next_failover_pool(
        &self,
        operation: &'static str,
        failed: &MySqlPool,
        err: &sqlx::Error,
    ) -> Option<MySqlPool> {
        if !self.pool.supports_failover() {
            return None;
        }
        match self.pool.resolve_pool() {
            Ok(candidate) if !Self::same_pool(failed, &candidate) => {
                debug!(
                    operation,
                    error = %err,
                    "Failing over to another pool from PoolResolver"
                );
                Some(candidate)
            }
            _ => None,
        }
    }

    /// Opens a transaction with transparent multi-pool failover on dead/draining hosts and one
    /// same-pool retry if an established idle connection was dropped by the server/proxy.
    async fn begin_tx(
        &self,
        operation: &'static str,
    ) -> Result<Transaction<'static, MySql>, ProviderError> {
        let mut pool = self.acquire_pool(operation)?;
        let mut failover_attempts = 0usize;
        let mut dropped_retry_used = false;
        let mut conflict_attempts = 0usize;

        loop {
            match pool.begin().await {
                Ok(tx) => return Ok(tx),
                Err(err)
                    if is_pool_failover_error(&err)
                        && failover_attempts + 1 < MAX_POOL_FAILOVER_ATTEMPTS =>
                {
                    if let Some(next) = self.next_failover_pool(operation, &pool, &err) {
                        failover_attempts += 1;
                        pool = next;
                        continue;
                    }
                    if is_dropped_connection_error(&err) && !dropped_retry_used {
                        dropped_retry_used = true;
                        debug!(operation, error = %err, "Retrying transaction start after dropped connection");
                        continue;
                    }
                    return Err(sqlx_to_provider_error(operation, err));
                }
                Err(err)
                    if is_tx_abort_conflict(&err) && conflict_attempts + 1 < MAX_TX_RETRIES =>
                {
                    conflict_attempts += 1;
                    let backoff_ms = 5 * (conflict_attempts as u64);
                    debug!(
                        operation,
                        attempt = conflict_attempts,
                        backoff_ms,
                        error = %err,
                        "Retrying transaction start after transient database error"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    if let Ok(fresh) = self.pool.resolve_pool() {
                        pool = fresh;
                    }
                }
                Err(err) => return Err(sqlx_to_provider_error(operation, err)),
            }
        }
    }

    /// Executes an idempotent read or single-statement operation with multi-pool failover and
    /// short-backoff retries on transient server-aborted conflicts.
    pub(crate) async fn run_read<T, F, Fut>(
        &self,
        operation: &'static str,
        mut op: F,
    ) -> Result<T, ProviderError>
    where
        F: FnMut(MySqlPool) -> Fut,
        Fut: Future<Output = Result<T, sqlx::Error>>,
    {
        let mut pool = self.acquire_pool(operation)?;
        let mut failover_attempts = 0usize;
        let mut dropped_retry_used = false;
        let mut conflict_attempts = 0usize;

        loop {
            match op(pool.clone()).await {
                Ok(val) => return Ok(val),
                Err(err)
                    if is_pool_failover_error(&err)
                        && failover_attempts + 1 < MAX_POOL_FAILOVER_ATTEMPTS =>
                {
                    if let Some(next) = self.next_failover_pool(operation, &pool, &err) {
                        failover_attempts += 1;
                        pool = next;
                        continue;
                    }
                    if is_dropped_connection_error(&err) && !dropped_retry_used {
                        dropped_retry_used = true;
                        debug!(operation, error = %err, "Retrying operation after dropped connection");
                        continue;
                    }
                    return Err(sqlx_to_provider_error(operation, err));
                }
                Err(err)
                    if is_tx_abort_conflict(&err) && conflict_attempts + 1 < MAX_TX_RETRIES =>
                {
                    conflict_attempts += 1;
                    let backoff_ms = 5 * (conflict_attempts as u64);
                    debug!(
                        operation,
                        attempt = conflict_attempts,
                        backoff_ms,
                        error = %err,
                        "Retrying operation after transient database error"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    if let Ok(fresh) = self.pool.resolve_pool() {
                        pool = fresh;
                    }
                }
                Err(err) => return Err(sqlx_to_provider_error(operation, err)),
            }
        }
    }

    /// Executes a transactional operation with pre-commit pool failover and server-aborted
    /// conflict / queue-ID collision retries. Ambiguous transport errors during `tx.commit()`
    /// are never retried locally and surface as retryable [`ProviderError`]s.
    pub(crate) async fn run_tx<T, F, Fut>(
        &self,
        operation: &'static str,
        mut op: F,
    ) -> Result<T, ProviderError>
    where
        F: FnMut(Transaction<'static, MySql>) -> Fut,
        Fut: Future<Output = Result<T, TxError>>,
    {
        let mut pool = self.acquire_pool(operation)?;
        let mut failover_attempts = 0usize;
        let mut dropped_retry_used = false;
        let mut conflict_attempts = 0usize;

        loop {
            let tx = match pool.begin().await {
                Ok(tx) => tx,
                Err(err)
                    if is_pool_failover_error(&err)
                        && failover_attempts + 1 < MAX_POOL_FAILOVER_ATTEMPTS =>
                {
                    if let Some(next) = self.next_failover_pool(operation, &pool, &err) {
                        failover_attempts += 1;
                        pool = next;
                        continue;
                    }
                    if is_dropped_connection_error(&err) && !dropped_retry_used {
                        dropped_retry_used = true;
                        debug!(operation, error = %err, "Retrying transaction start after dropped connection");
                        continue;
                    }
                    return Err(sqlx_to_provider_error(operation, err));
                }
                Err(err)
                    if is_tx_abort_conflict(&err) && conflict_attempts + 1 < MAX_TX_RETRIES =>
                {
                    conflict_attempts += 1;
                    let backoff_ms = 2 * (conflict_attempts as u64);
                    debug!(
                        operation,
                        attempt = conflict_attempts,
                        backoff_ms,
                        error = %err,
                        "Retrying transaction start after transient database conflict"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    if let Ok(fresh) = self.pool.resolve_pool() {
                        pool = fresh;
                    }
                    continue;
                }
                Err(err) => return Err(sqlx_to_provider_error(operation, err)),
            };

            match op(tx).await {
                Ok(val) => return Ok(val),
                Err(TxError::Provider(err)) => return Err(err),
                Err(TxError::QueueIdCollision(err)) => {
                    if conflict_attempts + 1 < MAX_TX_RETRIES {
                        conflict_attempts += 1;
                        debug!(
                            operation,
                            attempt = conflict_attempts,
                            "Retrying transaction after queue sequence ID collision"
                        );
                        tokio::time::sleep(Duration::from_millis(conflict_attempts as u64)).await;
                        continue;
                    }
                    return Err(ProviderError::retryable(operation, err.to_string()));
                }
                Err(TxError::BeforeCommit(err)) => {
                    if is_pool_failover_error(&err)
                        && failover_attempts + 1 < MAX_POOL_FAILOVER_ATTEMPTS
                    {
                        if let Some(next) = self.next_failover_pool(operation, &pool, &err) {
                            failover_attempts += 1;
                            pool = next;
                            continue;
                        }
                        if is_dropped_connection_error(&err) && !dropped_retry_used {
                            dropped_retry_used = true;
                            debug!(operation, error = %err, "Retrying transaction after pre-commit dropped connection");
                            continue;
                        }
                    }
                    if is_tx_abort_conflict(&err) && conflict_attempts + 1 < MAX_TX_RETRIES {
                        conflict_attempts += 1;
                        let backoff_ms = 2 * (conflict_attempts as u64);
                        debug!(
                            operation,
                            attempt = conflict_attempts,
                            backoff_ms,
                            error = %err,
                            "Retrying transaction after transient database conflict"
                        );
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        if let Ok(fresh) = self.pool.resolve_pool() {
                            pool = fresh;
                        }
                        continue;
                    }
                    return Err(sqlx_to_provider_error(operation, err));
                }
                Err(TxError::Commit(err)) => {
                    if is_tx_abort_conflict(&err) && conflict_attempts + 1 < MAX_TX_RETRIES {
                        conflict_attempts += 1;
                        let backoff_ms = 2 * (conflict_attempts as u64);
                        debug!(
                            operation,
                            attempt = conflict_attempts,
                            backoff_ms,
                            error = %err,
                            "Retrying transaction after commit conflict"
                        );
                        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                        if let Ok(fresh) = self.pool.resolve_pool() {
                            pool = fresh;
                        }
                        continue;
                    }
                    return Err(sqlx_to_provider_error(operation, err));
                }
            }
        }
    }

    fn generate_lock_token() -> String {
        format!("lock_{}", uuid::Uuid::new_v4())
    }

    fn event_type_name(kind: &EventKind) -> &'static str {
        match kind {
            EventKind::OrchestrationStarted { .. } => "OrchestrationStarted",
            EventKind::OrchestrationCompleted { .. } => "OrchestrationCompleted",
            EventKind::OrchestrationFailed { .. } => "OrchestrationFailed",
            EventKind::OrchestrationContinuedAsNew { .. } => "OrchestrationContinuedAsNew",
            EventKind::ActivityScheduled { .. } => "ActivityScheduled",
            EventKind::ActivityCompleted { .. } => "ActivityCompleted",
            EventKind::ActivityFailed { .. } => "ActivityFailed",
            EventKind::ActivityCancelRequested { .. } => "ActivityCancelRequested",
            EventKind::TimerCreated { .. } => "TimerCreated",
            EventKind::TimerFired { .. } => "TimerFired",
            EventKind::ExternalSubscribed { .. } => "ExternalSubscribed",
            EventKind::ExternalEvent { .. } => "ExternalEvent",
            EventKind::SubOrchestrationScheduled { .. } => "SubOrchestrationScheduled",
            EventKind::SubOrchestrationCompleted { .. } => "SubOrchestrationCompleted",
            EventKind::SubOrchestrationFailed { .. } => "SubOrchestrationFailed",
            EventKind::SubOrchestrationCancelRequested { .. } => "SubOrchestrationCancelRequested",
            EventKind::OrchestrationCancelRequested { .. } => "OrchestrationCancelRequested",
            EventKind::ExternalSubscribedCancelled { .. } => "ExternalSubscribedCancelled",
            EventKind::QueueSubscribed { .. } => "ExternalSubscribedPersistent",
            EventKind::QueueEventDelivered { .. } => "ExternalEventPersistent",
            EventKind::QueueSubscriptionCancelled { .. } => "ExternalSubscribedPersistentCancelled",
            EventKind::OrchestrationChained { .. } => "OrchestrationChained",
            EventKind::CustomStatusUpdated { .. } => "CustomStatusUpdated",
            EventKind::KeyValueSet { .. } => "KeyValueSet",
            EventKind::KeyValueCleared { .. } => "KeyValueCleared",
            EventKind::KeyValuesCleared => "KeyValuesCleared",
            #[cfg(feature = "replay-version-test")]
            EventKind::ExternalSubscribed2 { .. } => "ExternalSubscribed2",
            #[cfg(feature = "replay-version-test")]
            EventKind::ExternalEvent2 { .. } => "ExternalEvent2",
        }
    }

    fn build_tag_clause(filter: &TagFilter) -> (String, Vec<String>) {
        match filter {
            TagFilter::DefaultOnly => ("q.tag IS NULL".to_string(), Vec::new()),
            TagFilter::Tags(set) if set.is_empty() => ("1=0".to_string(), Vec::new()),
            TagFilter::Tags(set) => {
                let mut tags: Vec<String> = set.iter().cloned().collect();
                tags.sort();
                let placeholders = vec!["?"; tags.len()].join(", ");
                (format!("q.tag IN ({placeholders})"), tags)
            }
            TagFilter::DefaultAnd(set) if set.is_empty() => {
                ("q.tag IS NULL".to_string(), Vec::new())
            }
            TagFilter::DefaultAnd(set) => {
                let mut tags: Vec<String> = set.iter().cloned().collect();
                tags.sort();
                let placeholders = vec!["?"; tags.len()].join(", ");
                (
                    format!("(q.tag IS NULL OR q.tag IN ({placeholders}))"),
                    tags,
                )
            }
            TagFilter::Any => ("1=1".to_string(), Vec::new()),
            TagFilter::None => ("1=0".to_string(), Vec::new()),
        }
    }

    async fn read_history_in_tx(
        &self,
        tx: &mut Transaction<'_, MySql>,
        instance: &str,
        execution_id: Option<u64>,
    ) -> Result<StoredHistory, ProviderError> {
        let error = |e| sqlx_to_provider_error("fetch_orchestration_item", e);
        let exec_id: i64 = match execution_id {
            Some(id) => id as i64,
            None => {
                let sql = format!(
                    "SELECT COALESCE(MAX(execution_id), 1) FROM {} WHERE instance_id = ?",
                    self.tables.executions
                );
                sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql.as_str()))
                    .bind(instance)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(error)?
            }
        };

        let sql = format!(
            "SELECT event_data FROM {} WHERE instance_id = ? AND execution_id = ? ORDER BY event_id ASC",
            self.tables.history
        );
        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(instance)
            .bind(exec_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(error)?;

        let mut events = Vec::with_capacity(rows.len());
        for (idx, raw) in rows.into_iter().enumerate() {
            match serde_json::from_str(&raw) {
                Ok(event) => events.push(event),
                Err(e) => {
                    return Ok(StoredHistory::Corrupt(format!(
                        "Failed to deserialize history event at position {idx} for instance '{instance}' execution {exec_id}: {e}"
                    )));
                }
            }
        }
        Ok(StoredHistory::Events(events))
    }

    /// Project live deltas and the stored rows that have no delta (including no tombstone).
    /// Both arms bind the same instance. The projection is an internal SQL fragment.
    fn effective_kv_sql(&self, projection: &'static str) -> String {
        format!(
            "SELECT {projection} FROM {delta} v WHERE v.instance_id = ? AND v.value IS NOT NULL \
             UNION ALL \
             SELECT {projection} FROM {store} v WHERE v.instance_id = ? AND NOT EXISTS (\
                 SELECT 1 FROM {delta} d WHERE d.instance_id = v.instance_id AND d.kv_key = v.kv_key)",
            delta = self.tables.kv_delta,
            store = self.tables.kv_store
        )
    }

    async fn get_kv_snapshot_in_tx(
        &self,
        tx: &mut Transaction<'_, MySql>,
        instance: &str,
    ) -> Result<HashMap<String, KvEntry>, ProviderError> {
        let sql = format!(
            "SELECT kv_key, value, last_updated_at_ms FROM {} WHERE instance_id = ?",
            self.tables.kv_store
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(instance)
            .fetch_all(&mut **tx)
            .await
            .map_err(|e| sqlx_to_provider_error("get_kv_snapshot_in_tx", e))?;

        let mut map = HashMap::with_capacity(rows.len());
        for row in rows {
            let key: String = row
                .try_get("kv_key")
                .map_err(|e| sqlx_to_provider_error("get_kv_snapshot_in_tx", e))?;
            let value: String = row
                .try_get("value")
                .map_err(|e| sqlx_to_provider_error("get_kv_snapshot_in_tx", e))?;
            let ts: i64 = row
                .try_get("last_updated_at_ms")
                .map_err(|e| sqlx_to_provider_error("get_kv_snapshot_in_tx", e))?;
            map.insert(
                key,
                KvEntry {
                    value,
                    last_updated_at_ms: ts.max(0) as u64,
                },
            );
        }
        Ok(map)
    }

    async fn append_history_in_tx(
        &self,
        tx: &mut Transaction<'_, MySql>,
        instance: &str,
        execution_id: u64,
        events: &[Event],
        packet_limit: u64,
        operation: &'static str,
    ) -> Result<(), TxError> {
        if events.is_empty() {
            return Ok(());
        }
        for event in events {
            if event.event_id() == 0 {
                return Err(TxError::Provider(ProviderError::permanent(
                    "append_history",
                    "event_id must be set by runtime (got 0)",
                )));
            }
        }

        let created_at = now_millis();
        let mut batch = InsertBatch::new(
            format!(
                "INSERT INTO {} (instance_id, execution_id, event_id, event_type, event_data, created_at) VALUES ",
                self.tables.history
            ),
            packet_limit,
        );
        let write_error = |err| {
            if is_duplicate_key_error(&err) {
                TxError::Provider(ProviderError::permanent(
                    operation,
                    format!("Duplicate event_id: {err}"),
                ))
            } else {
                TxError::BeforeCommit(err)
            }
        };

        for event in events {
            let event_type = Self::event_type_name(&event.kind);
            let event_data = serde_json::to_string(event).map_err(|e| {
                TxError::Provider(ProviderError::permanent(
                    "append_history",
                    format!("Event serialization error: {e}"),
                ))
            })?;
            batch
                .push(
                    tx,
                    instance.len() + event_type.len() + event_data.len(),
                    |mut row| {
                        row.push_bind(instance)
                            .push_bind(execution_id as i64)
                            .push_bind(event.event_id() as i64)
                            .push_bind(event_type)
                            .push_bind(event_data)
                            .push_bind(created_at);
                    },
                )
                .await
                .map_err(write_error)?;
        }
        batch.flush(tx).await.map_err(write_error)
    }

    async fn try_claim_orchestration_instance(
        &self,
        instance_id: &str,
        lock_timeout: Duration,
        version_range: Option<&SemverRange>,
    ) -> Result<Option<(OrchestrationItem, String, u32)>, ProviderError> {
        let mut tx = self.begin_tx("fetch_orchestration_item").await?;

        // 1. Lock Order Step 1: Acquire/steal instance_locks row FIRST.
        let select_lock_sql = format!(
            "SELECT locked_until FROM {} WHERE instance_id = ? FOR UPDATE",
            self.tables.instance_locks
        );
        let existing_lock = match sqlx::query(sqlx::AssertSqlSafe(select_lock_sql.as_str()))
            .bind(instance_id)
            .fetch_optional(&mut *tx)
            .await
        {
            Ok(row) => row,
            Err(e) if is_candidate_contention(&e) => {
                let _ = tx.rollback().await;
                return Ok(None);
            }
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(sqlx_to_provider_error("fetch_orchestration_item", e));
            }
        };

        let now_ms = now_millis();
        let lock_token = Self::generate_lock_token();
        let locked_until = offset_millis(now_ms, lock_timeout);

        if let Some(lock_row) = existing_lock {
            let existing_until: i64 = lock_row
                .try_get("locked_until")
                .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;
            if existing_until > now_ms {
                let _ = tx.rollback().await;
                return Ok(None);
            }
            let steal_sql = format!(
                "UPDATE {} SET lock_token = ?, locked_until = ?, locked_at = ? WHERE instance_id = ?",
                self.tables.instance_locks
            );
            match sqlx::query(sqlx::AssertSqlSafe(steal_sql.as_str()))
                .bind(&lock_token)
                .bind(locked_until)
                .bind(now_ms)
                .bind(instance_id)
                .execute(&mut *tx)
                .await
            {
                Ok(_) => {}
                Err(e) if is_candidate_contention(&e) => {
                    let _ = tx.rollback().await;
                    return Ok(None);
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    return Err(sqlx_to_provider_error("fetch_orchestration_item", e));
                }
            }
        } else {
            let insert_lock_sql = format!(
                "INSERT INTO {} (instance_id, lock_token, locked_until, locked_at) VALUES (?, ?, ?, ?)",
                self.tables.instance_locks
            );
            match sqlx::query(sqlx::AssertSqlSafe(insert_lock_sql.as_str()))
                .bind(instance_id)
                .bind(&lock_token)
                .bind(locked_until)
                .bind(now_ms)
                .execute(&mut *tx)
                .await
            {
                Ok(_) => {}
                Err(e) if is_duplicate_key_error(&e) || is_candidate_contention(&e) => {
                    let _ = tx.rollback().await;
                    return Ok(None);
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    return Err(sqlx_to_provider_error("fetch_orchestration_item", e));
                }
            }
        }

        // Re-verify capability filter under instance lock so concurrent metadata updates cannot slip by,
        // and incompatible instances are rolled back without leaving any lock or attempt increment.
        if let Some(range) = version_range {
            let cap_sql = format!(
                "SELECT e.duroxide_version_major, e.duroxide_version_minor, e.duroxide_version_patch \
                 FROM {} i \
                 JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id \
                 WHERE i.instance_id = ?",
                self.tables.instances, self.tables.executions
            );
            if let Some(vrow) = sqlx::query(sqlx::AssertSqlSafe(cap_sql.as_str()))
                .bind(instance_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?
            {
                let error = |e| sqlx_to_provider_error("fetch_orchestration_item", e);
                let major: Option<i64> = vrow.try_get("duroxide_version_major").map_err(error)?;
                let minor: Option<i64> = vrow.try_get("duroxide_version_minor").map_err(error)?;
                let patch: Option<i64> = vrow.try_get("duroxide_version_patch").map_err(error)?;
                if let (Some(maj), Some(min), Some(pat)) = (major, minor, patch) {
                    let pinned = (maj as u64, min as u64, pat as u64);
                    let lower = (range.min.major, range.min.minor, range.min.patch);
                    let upper = (range.max.major, range.max.minor, range.max.patch);
                    if !(lower..=upper).contains(&pinned) {
                        let _ = tx.rollback().await;
                        return Ok(None);
                    }
                }
            }
        }

        // 2. Lock Order Step 2: Tag all currently visible orchestrator_queue messages for this instance.
        let tag_msgs_sql = format!(
            "UPDATE {} SET lock_token = ?, locked_until = ?, attempt_count = attempt_count + 1 \
             WHERE instance_id = ? AND visible_at <= ?",
            self.tables.orchestrator_queue
        );
        let tagged = match sqlx::query(sqlx::AssertSqlSafe(tag_msgs_sql.as_str()))
            .bind(&lock_token)
            .bind(locked_until)
            .bind(instance_id)
            .bind(now_ms)
            .execute(&mut *tx)
            .await
        {
            Ok(res) => res,
            Err(e) if is_candidate_contention(&e) => {
                let _ = tx.rollback().await;
                return Ok(None);
            }
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(sqlx_to_provider_error("fetch_orchestration_item", e));
            }
        };

        if tagged.rows_affected() == 0 {
            let _ = tx.rollback().await;
            return Ok(None);
        }

        let fetch_msgs_sql = format!(
            "SELECT id, work_item, attempt_count FROM {} WHERE instance_id = ? AND lock_token = ? ORDER BY id ASC",
            self.tables.orchestrator_queue
        );
        let msg_rows = sqlx::query(sqlx::AssertSqlSafe(fetch_msgs_sql.as_str()))
            .bind(instance_id)
            .bind(&lock_token)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;

        if msg_rows.is_empty() {
            let _ = tx.rollback().await;
            return Ok(None);
        }

        let mut max_attempt_count: u32 = 0;
        let mut work_items: Vec<WorkItem> = Vec::with_capacity(msg_rows.len());
        for row in &msg_rows {
            let error = |e| sqlx_to_provider_error("fetch_orchestration_item", e);
            let msg_id: i64 = row.try_get("id").map_err(error)?;
            let attempts: i64 = row.try_get("attempt_count").map_err(error)?;
            max_attempt_count = max_attempt_count.max(attempts.max(0) as u32);
            let raw: String = row.try_get("work_item").map_err(error)?;
            match serde_json::from_str::<WorkItem>(&raw) {
                Ok(parsed) => work_items.push(parsed),
                Err(e) => {
                    warn!(
                        instance = %instance_id,
                        message_id = msg_id,
                        error = %e,
                        "Skipping malformed work item in orchestrator queue"
                    );
                }
            }
        }

        if work_items.is_empty() {
            // Malformed queue entries: drop locked poison entries cleanly and release lock.
            let del_q_sql = format!(
                "DELETE FROM {} WHERE instance_id = ? AND lock_token = ?",
                self.tables.orchestrator_queue
            );
            sqlx::query(sqlx::AssertSqlSafe(del_q_sql.as_str()))
                .bind(instance_id)
                .bind(&lock_token)
                .execute(&mut *tx)
                .await
                .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;
            let del_lock_sql = format!(
                "DELETE FROM {} WHERE instance_id = ? AND lock_token = ?",
                self.tables.instance_locks
            );
            sqlx::query(sqlx::AssertSqlSafe(del_lock_sql.as_str()))
                .bind(instance_id)
                .bind(&lock_token)
                .execute(&mut *tx)
                .await
                .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;
            tx.commit()
                .await
                .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;
            return Ok(None);
        }

        // 3. Load instance metadata & history.
        let inst_sql = format!(
            "SELECT orchestration_name, orchestration_version, current_execution_id FROM {} WHERE instance_id = ?",
            self.tables.instances
        );
        let info: Option<(String, Option<String>, i64)> =
            sqlx::query_as(sqlx::AssertSqlSafe(inst_sql))
                .bind(instance_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;
        let execution_id = info.as_ref().map(|(_, _, id)| (*id).max(1) as u64);
        let (mut history, history_error) = match self
            .read_history_in_tx(&mut tx, instance_id, execution_id)
            .await?
        {
            StoredHistory::Events(events) => (events, None),
            StoredHistory::Corrupt(message) => (Vec::new(), Some(message)),
        };
        let (orchestration_name, orchestration_version, current_execution_id) =
            if let Some((name, version, id)) = info {
                (
                    name,
                    version.unwrap_or_else(|| "unknown".to_string()),
                    id.max(1) as u64,
                )
            } else if let Some((name, version)) = history.iter().find_map(|e| {
                if let EventKind::OrchestrationStarted { name, version, .. } = &e.kind {
                    Some((name.clone(), version.clone()))
                } else {
                    None
                }
            }) {
                (name, version, 1u64)
            } else if let Some((orchestration, version)) =
                work_items.iter().find_map(|item| match item {
                    WorkItem::StartOrchestration {
                        orchestration,
                        version,
                        ..
                    }
                    | WorkItem::ContinueAsNew {
                        orchestration,
                        version,
                        ..
                    } => Some((orchestration.clone(), version.clone())),
                    _ => None,
                })
            {
                history.clear();
                (
                    orchestration,
                    version.unwrap_or_else(|| "unknown".to_string()),
                    1u64,
                )
            } else if let Some(message) = history_error {
                // No metadata or start message identifies the handler. Preserve the queue.
                let _ = tx.rollback().await;
                return Err(ProviderError::permanent(
                    "fetch_orchestration_item",
                    message,
                ));
            } else {
                let all_queue_messages = work_items
                    .iter()
                    .all(|item| matches!(item, WorkItem::QueueMessage { .. }));
                if all_queue_messages {
                    warn!(
                        instance = %instance_id,
                        message_count = work_items.len(),
                        "Dropping orphan queue messages enqueued before orchestration started"
                    );
                    let del_q_sql = format!(
                        "DELETE FROM {} WHERE instance_id = ? AND lock_token = ?",
                        self.tables.orchestrator_queue
                    );
                    sqlx::query(sqlx::AssertSqlSafe(del_q_sql.as_str()))
                        .bind(instance_id)
                        .bind(&lock_token)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;
                    let del_lock_sql = format!(
                        "DELETE FROM {} WHERE instance_id = ? AND lock_token = ?",
                        self.tables.instance_locks
                    );
                    sqlx::query(sqlx::AssertSqlSafe(del_lock_sql.as_str()))
                        .bind(instance_id)
                        .bind(&lock_token)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;
                    tx.commit()
                        .await
                        .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;
                    return Ok(None);
                }

                let _ = tx.rollback().await;
                return Ok(None);
            };

        let kv_snapshot = if let Some(error) = &history_error {
            warn!(instance = %instance_id, %error, "Returning orchestration item with corrupt history");
            HashMap::new()
        } else {
            self.get_kv_snapshot_in_tx(&mut tx, instance_id).await?
        };

        tx.commit()
            .await
            .map_err(|e| sqlx_to_provider_error("fetch_orchestration_item", e))?;

        debug!(
            instance = %instance_id,
            messages = work_items.len(),
            history_len = history.len(),
            "Fetched orchestration item"
        );

        Ok(Some((
            OrchestrationItem {
                instance: instance_id.to_string(),
                orchestration_name,
                execution_id: current_execution_id,
                version: orchestration_version,
                history,
                messages: work_items,
                history_error,
                kv_snapshot,
            },
            lock_token,
            max_attempt_count,
        )))
    }

    /// Look up the token through its index, then lock and recheck the primary-key row.
    /// The inner lookup is a nonlocking read. The outer locking read uses the same
    /// primary-key lock order as claims, even if the lease changed during lookup.
    async fn lock_orchestration_lease(
        &self,
        tx: &mut Transaction<'_, MySql>,
        token: &str,
    ) -> Result<Option<(String, i64)>, sqlx::Error> {
        let sql = format!(
            "SELECT l.instance_id, l.locked_until FROM {locks} l FORCE INDEX (PRIMARY) \
             WHERE l.instance_id = (SELECT t.instance_id FROM {locks} t WHERE t.lock_token = ? LIMIT 1) \
               AND l.lock_token = ? FOR UPDATE",
            locks = self.tables.instance_locks
        );
        sqlx::query_as(sqlx::AssertSqlSafe(sql))
            .bind(token)
            .bind(token)
            .fetch_optional(&mut **tx)
            .await
    }

    async fn try_claim_worker_candidate(
        &self,
        id: i64,
        candidate_session_id: Option<&str>,
        lock_timeout: Duration,
        session_cfg: Option<&SessionFetchConfig>,
    ) -> Result<Option<(WorkItem, String, u32)>, ProviderError> {
        let mut tx = self.begin_tx("fetch_work_item").await?;

        let now_ms = now_millis();

        // Lock Order: `sessions` FIRST (when session-bound), `worker_queue` SECOND.
        if let Some(sid) = candidate_session_id {
            let Some(cfg) = session_cfg else {
                let _ = tx.rollback().await;
                return Ok(None);
            };
            let session_locked_until = offset_millis(now_ms, cfg.lock_timeout);
            let select_sess_sql = format!(
                "SELECT worker_id, locked_until FROM {} WHERE session_id = ? FOR UPDATE",
                self.tables.sessions
            );
            let existing_sess = match sqlx::query(sqlx::AssertSqlSafe(select_sess_sql.as_str()))
                .bind(sid)
                .fetch_optional(&mut *tx)
                .await
            {
                Ok(row) => row,
                Err(e) if is_candidate_contention(&e) => {
                    let _ = tx.rollback().await;
                    return Ok(None);
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    return Err(sqlx_to_provider_error("fetch_work_item", e));
                }
            };

            if let Some(srow) = existing_sess {
                let owner: String = srow
                    .try_get("worker_id")
                    .map_err(|e| sqlx_to_provider_error("fetch_work_item", e))?;
                let until: i64 = srow
                    .try_get("locked_until")
                    .map_err(|e| sqlx_to_provider_error("fetch_work_item", e))?;
                if until > now_ms && owner != cfg.owner_id {
                    let _ = tx.rollback().await;
                    return Ok(None);
                }
                let update_sess_sql = format!(
                    "UPDATE {} SET worker_id = ?, locked_until = ?, last_activity_at = GREATEST(last_activity_at, ?) WHERE session_id = ?",
                    self.tables.sessions
                );
                match sqlx::query(sqlx::AssertSqlSafe(update_sess_sql.as_str()))
                    .bind(&cfg.owner_id)
                    .bind(session_locked_until)
                    .bind(now_ms)
                    .bind(sid)
                    .execute(&mut *tx)
                    .await
                {
                    Ok(_) => {}
                    Err(e) if is_candidate_contention(&e) => {
                        let _ = tx.rollback().await;
                        return Ok(None);
                    }
                    Err(e) => {
                        let _ = tx.rollback().await;
                        return Err(sqlx_to_provider_error("fetch_work_item", e));
                    }
                }
            } else {
                let insert_sess_sql = format!(
                    "INSERT INTO {} (session_id, worker_id, locked_until, last_activity_at) VALUES (?, ?, ?, ?)",
                    self.tables.sessions
                );
                match sqlx::query(sqlx::AssertSqlSafe(insert_sess_sql.as_str()))
                    .bind(sid)
                    .bind(&cfg.owner_id)
                    .bind(session_locked_until)
                    .bind(now_ms)
                    .execute(&mut *tx)
                    .await
                {
                    Ok(_) => {}
                    Err(e) if is_duplicate_key_error(&e) || is_candidate_contention(&e) => {
                        let _ = tx.rollback().await;
                        return Ok(None);
                    }
                    Err(e) => {
                        let _ = tx.rollback().await;
                        return Err(sqlx_to_provider_error("fetch_work_item", e));
                    }
                }
            }
        }

        let lock_token = Self::generate_lock_token();
        let locked_until = offset_millis(now_ms, lock_timeout);

        let claim_sql = format!(
            "UPDATE {} \
             SET lock_token = ?, locked_until = ?, attempt_count = attempt_count + 1 \
             WHERE id = ? AND visible_at <= ? AND (lock_token IS NULL OR locked_until <= ?)",
            self.tables.worker_queue
        );
        let claim_res = match sqlx::query(sqlx::AssertSqlSafe(claim_sql.as_str()))
            .bind(&lock_token)
            .bind(locked_until)
            .bind(id)
            .bind(now_ms)
            .bind(now_ms)
            .execute(&mut *tx)
            .await
        {
            Ok(res) => res,
            Err(e) if is_candidate_contention(&e) => {
                let _ = tx.rollback().await;
                return Ok(None);
            }
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(sqlx_to_provider_error("fetch_work_item", e));
            }
        };

        if claim_res.rows_affected() == 0 {
            let _ = tx.rollback().await;
            return Ok(None);
        }

        let read_claimed_sql = format!(
            "SELECT work_item, attempt_count FROM {} WHERE id = ? AND lock_token = ?",
            self.tables.worker_queue
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(read_claimed_sql.as_str()))
            .bind(id)
            .bind(&lock_token)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| sqlx_to_provider_error("fetch_work_item", e))?;

        let Some(row) = row else {
            let _ = tx.rollback().await;
            return Ok(None);
        };

        let raw_item: String = row
            .try_get("work_item")
            .map_err(|e| sqlx_to_provider_error("fetch_work_item", e))?;
        let attempt_count: i64 = row
            .try_get("attempt_count")
            .map_err(|e| sqlx_to_provider_error("fetch_work_item", e))?;

        let parsed: WorkItem = match serde_json::from_str(&raw_item) {
            Ok(item) => item,
            Err(e) => {
                let _ = tx.rollback().await;
                return Err(ProviderError::permanent(
                    "fetch_work_item",
                    format!("Deserialization error: {e}"),
                ));
            }
        };

        tx.commit()
            .await
            .map_err(|e| sqlx_to_provider_error("fetch_work_item", e))?;

        Ok(Some((parsed, lock_token, attempt_count.max(1) as u32)))
    }

    /// Best-effort bump of `sessions.last_activity_at` after a session-bound worker ack or
    /// lock renewal. Samples a fresh timestamp after the preceding `worker_queue` write so
    /// slow commits cannot back-date activity, keeps updates monotonic with `GREATEST`, and
    /// retries transient conflicts / pool failovers before logging a warning.
    async fn touch_session_activity(&self, session_id: &str) {
        let sess_sql = format!(
            "UPDATE {} SET last_activity_at = GREATEST(last_activity_at, ?) \
             WHERE session_id = ? AND locked_until > ?",
            self.tables.sessions
        );
        if let Err(err) = self
            .run_read("touch_session_activity", |pool| {
                let sess_sql = sess_sql.clone();
                async move {
                    let activity_ms = now_millis();
                    sqlx::query(sqlx::AssertSqlSafe(sess_sql))
                        .bind(activity_ms)
                        .bind(session_id)
                        .bind(activity_ms)
                        .execute(&pool)
                        .await
                        .map(|_| ())
                }
            })
            .await
        {
            warn!(
                session_id = %session_id,
                error = %err,
                "Best-effort session last_activity_at update failed"
            );
        }
    }
}

#[async_trait::async_trait]
impl<P: PoolResolver> Provider for MysqlProvider<P> {
    fn name(&self) -> &str {
        "mysql-tidb"
    }

    fn version(&self) -> &str {
        env!("CARGO_PKG_VERSION")
    }

    async fn fetch_orchestration_item(
        &self,
        lock_timeout: Duration,
        _poll_timeout: Duration,
        filter: Option<&DispatcherCapabilityFilter>,
    ) -> Result<Option<(OrchestrationItem, String, u32)>, ProviderError> {
        // Duroxide 0.2.1 validates only the first supported range.
        let version_range = if let Some(cap_filter) = filter {
            match cap_filter.supported_duroxide_versions.first() {
                Some(range) => Some(range),
                None => return Ok(None),
            }
        } else {
            None
        };

        let batch_limit = self.candidate_batch_size;

        // A full window of events for instances that haven't started must not
        // hide runnable work forever. Rotate by each instance's oldest visible
        // message, wrapping within the same query so earlier starts stay visible.
        let cursor = self.orchestration_cursor.load(Ordering::Relaxed);
        let candidates: Vec<(String, i64)> = if let Some(range) = version_range {
            let sql = format!(
                "SELECT q.instance_id, MIN(q.id) AS min_id \
                 FROM {} q \
                 LEFT JOIN {} il ON q.instance_id = il.instance_id \
                 LEFT JOIN {} i ON q.instance_id = i.instance_id \
                 LEFT JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id \
                 WHERE q.visible_at <= ? \
                   AND (il.instance_id IS NULL OR il.locked_until <= ?) \
                   AND ( \
                     e.duroxide_version_major IS NULL \
                     OR ((CAST(e.duroxide_version_major AS UNSIGNED), CAST(e.duroxide_version_minor AS UNSIGNED), CAST(e.duroxide_version_patch AS UNSIGNED)) >= (?, ?, ?) \
                       AND (CAST(e.duroxide_version_major AS UNSIGNED), CAST(e.duroxide_version_minor AS UNSIGNED), CAST(e.duroxide_version_patch AS UNSIGNED)) <= (?, ?, ?)) \
                   ) \
                 GROUP BY q.instance_id \
                 ORDER BY (MIN(q.id) <= ?) ASC, min_id ASC \
                 LIMIT ?",
                self.tables.orchestrator_queue,
                self.tables.instance_locks,
                self.tables.instances,
                self.tables.executions
            );
            self.run_read("fetch_orchestration_item", |pool| {
                let sql = sql.clone();
                async move {
                    let now_ms = now_millis();
                    sqlx::query_as(sqlx::AssertSqlSafe(sql))
                        .bind(now_ms)
                        .bind(now_ms)
                        .bind(range.min.major)
                        .bind(range.min.minor)
                        .bind(range.min.patch)
                        .bind(range.max.major)
                        .bind(range.max.minor)
                        .bind(range.max.patch)
                        .bind(cursor)
                        .bind(batch_limit)
                        .fetch_all(&pool)
                        .await
                }
            })
            .await?
        } else {
            let sql = format!(
                "SELECT q.instance_id, MIN(q.id) AS min_id \
                 FROM {} q \
                 LEFT JOIN {} il ON q.instance_id = il.instance_id \
                 WHERE q.visible_at <= ? \
                   AND (il.instance_id IS NULL OR il.locked_until <= ?) \
                 GROUP BY q.instance_id \
                 ORDER BY (MIN(q.id) <= ?) ASC, min_id ASC \
                 LIMIT ?",
                self.tables.orchestrator_queue, self.tables.instance_locks
            );
            self.run_read("fetch_orchestration_item", |pool| {
                let sql = sql.clone();
                async move {
                    let now_ms = now_millis();
                    sqlx::query_as(sqlx::AssertSqlSafe(sql))
                        .bind(now_ms)
                        .bind(now_ms)
                        .bind(cursor)
                        .bind(batch_limit)
                        .fetch_all(&pool)
                        .await
                }
            })
            .await?
        };

        let full = candidates.len() == batch_limit as usize;
        let mut next = 0;
        let mut result = None;
        for (candidate, min_id) in candidates {
            result = self
                .try_claim_orchestration_instance(&candidate, lock_timeout, version_range)
                .await?;
            if result.is_some() {
                break;
            }
            next = min_id;
        }

        // Resume oldest-first after a claim or a short page. The cursor is
        // only a scheduling hint. A stale poll must not undo another's progress.
        if !full || result.is_some() {
            next = 0;
        }
        if next != cursor {
            let _ = self.orchestration_cursor.compare_exchange(
                cursor,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
        Ok(result)
    }

    async fn ack_orchestration_item(
        &self,
        lock_token: &str,
        execution_id: u64,
        history_delta: Vec<Event>,
        worker_items: Vec<WorkItem>,
        orchestrator_items: Vec<WorkItem>,
        metadata: ExecutionMetadata,
        cancelled_activities: Vec<ScheduledActivityIdentifier>,
    ) -> Result<(), ProviderError> {
        self.run_tx("ack_orchestration_item", |tx| {
            self.ack_orchestration_item_once(
                tx,
                lock_token,
                execution_id,
                &history_delta,
                &worker_items,
                &orchestrator_items,
                &metadata,
                &cancelled_activities,
            )
        })
        .await
    }

    async fn abandon_orchestration_item(
        &self,
        lock_token: &str,
        delay: Option<Duration>,
        ignore_attempt: bool,
    ) -> Result<(), ProviderError> {
        self.run_tx("abandon_orchestration_item", |mut tx| async move {
            let Some((instance_id, _)) = self
                .lock_orchestration_lease(&mut tx, lock_token)
                .await
                .map_err(TxError::BeforeCommit)?
            else {
                let _ = tx.rollback().await;
                return Err(TxError::Provider(ProviderError::permanent(
                    "abandon_orchestration_item",
                    "Invalid lock token",
                )));
            };

            // Step 2: Update only the orchestrator_queue rows tagged by this fetch, releasing their lock_token.
            match (ignore_attempt, delay) {
                (true, Some(d)) => {
                    let visible_at = timestamp_after(d);
                    let sql = format!(
                        "UPDATE {} SET lock_token = NULL, locked_until = NULL, visible_at = ?, \
                         attempt_count = IF(attempt_count > 0, attempt_count - 1, 0) \
                         WHERE instance_id = ? AND lock_token = ?",
                        self.tables.orchestrator_queue
                    );
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(visible_at)
                        .bind(&instance_id)
                        .bind(lock_token)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                }
                (true, None) => {
                    let sql = format!(
                        "UPDATE {} SET lock_token = NULL, locked_until = NULL, \
                         attempt_count = IF(attempt_count > 0, attempt_count - 1, 0) \
                         WHERE instance_id = ? AND lock_token = ?",
                        self.tables.orchestrator_queue
                    );
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(&instance_id)
                        .bind(lock_token)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                }
                (false, Some(d)) => {
                    let visible_at = timestamp_after(d);
                    let sql = format!(
                        "UPDATE {} SET lock_token = NULL, locked_until = NULL, visible_at = ? \
                         WHERE instance_id = ? AND lock_token = ?",
                        self.tables.orchestrator_queue
                    );
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(visible_at)
                        .bind(&instance_id)
                        .bind(lock_token)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                }
                (false, None) => {
                    let sql = format!(
                        "UPDATE {} SET lock_token = NULL, locked_until = NULL \
                         WHERE instance_id = ? AND lock_token = ?",
                        self.tables.orchestrator_queue
                    );
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(&instance_id)
                        .bind(lock_token)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                }
            }

            let del_lock_sql = format!(
                "DELETE FROM {} WHERE instance_id = ? AND lock_token = ?",
                self.tables.instance_locks
            );
            let removed = sqlx::query(sqlx::AssertSqlSafe(del_lock_sql))
                .bind(&instance_id)
                .bind(lock_token)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;

            if removed.rows_affected() == 0 {
                let _ = tx.rollback().await;
                return Err(TxError::Provider(ProviderError::permanent(
                    "abandon_orchestration_item",
                    "Invalid lock token",
                )));
            }

            tx.commit().await.map_err(TxError::Commit)?;
            Ok(())
        })
        .await
    }

    async fn renew_orchestration_item_lock(
        &self,
        token: &str,
        extend_for: Duration,
    ) -> Result<(), ProviderError> {
        self.run_tx("renew_orchestration_item_lock", |mut tx| async move {
            let Some((instance_id, current_until)) = self
                .lock_orchestration_lease(&mut tx, token)
                .await
                .map_err(TxError::BeforeCommit)?
            else {
                let _ = tx.rollback().await;
                return Err(TxError::Provider(ProviderError::permanent(
                    "renew_orchestration_item_lock",
                    "Lock token invalid, expired, or already acked",
                )));
            };
            let now_ms = now_millis();
            if current_until <= now_ms {
                let _ = tx.rollback().await;
                return Err(TxError::Provider(ProviderError::permanent(
                    "renew_orchestration_item_lock",
                    "Lock token invalid, expired, or already acked",
                )));
            }

            // Never shorten an existing lease.
            let new_until = current_until.max(offset_millis(now_ms, extend_for));

            let update_il_sql = format!(
                "UPDATE {} SET locked_until = ? WHERE instance_id = ? AND lock_token = ?",
                self.tables.instance_locks
            );
            let updated = sqlx::query(sqlx::AssertSqlSafe(update_il_sql))
                .bind(new_until)
                .bind(&instance_id)
                .bind(token)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;

            if updated.rows_affected() == 0 {
                let _ = tx.rollback().await;
                return Err(TxError::Provider(ProviderError::permanent(
                    "renew_orchestration_item_lock",
                    "Lock token invalid, expired, or already acked",
                )));
            }

            // Step 2: Extend matching orchestrator_queue rows SECOND.
            let update_oq_sql = format!(
                "UPDATE {} SET locked_until = ? WHERE instance_id = ? AND lock_token = ?",
                self.tables.orchestrator_queue
            );
            sqlx::query(sqlx::AssertSqlSafe(update_oq_sql))
                .bind(new_until)
                .bind(&instance_id)
                .bind(token)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;

            tx.commit().await.map_err(TxError::Commit)?;
            Ok(())
        })
        .await
    }

    async fn read(&self, instance: &str) -> Result<Vec<Event>, ProviderError> {
        let exec_sql = format!(
            "SELECT COALESCE(MAX(execution_id), 1) FROM {} WHERE instance_id = ?",
            self.tables.executions
        );
        let exec_id: i64 = self
            .run_read("read", |pool| {
                let exec_sql = exec_sql.clone();
                async move {
                    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(exec_sql))
                        .bind(instance)
                        .fetch_one(&pool)
                        .await
                }
            })
            .await?;

        self.read_with_execution(instance, exec_id.max(1) as u64)
            .await
    }

    async fn read_with_execution(
        &self,
        instance: &str,
        execution_id: u64,
    ) -> Result<Vec<Event>, ProviderError> {
        let sql = format!(
            "SELECT event_data FROM {} WHERE instance_id = ? AND execution_id = ? ORDER BY event_id ASC",
            self.tables.history
        );
        let rows: Vec<String> = self
            .run_read("read_with_execution", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .bind(execution_id as i64)
                        .fetch_all(&pool)
                        .await
                }
            })
            .await?;

        let mut events = Vec::with_capacity(rows.len());
        for raw in rows {
            let event: Event = serde_json::from_str(&raw).map_err(|e| {
                ProviderError::permanent(
                    "read_with_execution",
                    format!("Failed to deserialize event: {e}"),
                )
            })?;
            events.push(event);
        }
        Ok(events)
    }

    async fn append_with_execution(
        &self,
        instance: &str,
        execution_id: u64,
        new_events: Vec<Event>,
    ) -> Result<(), ProviderError> {
        self.run_tx("append_with_execution", |mut tx| {
            let new_events = &new_events;
            async move {
                let packet_limit = packet_limit(&mut tx, new_events.len())
                    .await
                    .map_err(TxError::BeforeCommit)?;
                self.append_history_in_tx(
                    &mut tx,
                    instance,
                    execution_id,
                    new_events,
                    packet_limit,
                    "append_with_execution",
                )
                .await?;
                tx.commit().await.map_err(TxError::Commit)?;
                Ok(())
            }
        })
        .await
    }

    async fn enqueue_for_orchestrator(
        &self,
        item: WorkItem,
        delay: Option<Duration>,
    ) -> Result<(), ProviderError> {
        let Some(instance) = MysqlProvider::extract_orchestrator_instance(&item) else {
            return Err(ProviderError::permanent(
                "enqueue_for_orchestrator",
                "Invalid work item type for orchestrator queue",
            ));
        };

        let raw = serde_json::to_string(&item).map_err(|e| {
            ProviderError::permanent(
                "enqueue_for_orchestrator",
                format!("Serialization error: {e}"),
            )
        })?;
        let sql = format!(
            "INSERT INTO {} (id, instance_id, work_item, visible_at, created_at) VALUES (?, ?, ?, ?, ?)",
            self.tables.orchestrator_queue
        );

        let mut pool = self.acquire_pool("enqueue_for_orchestrator")?;
        let mut failover_attempts = 0usize;
        let mut conflict_attempts = 0usize;

        loop {
            let now_ms = now_millis();
            let visible_at = match (&item, delay) {
                (_, Some(d)) => offset_millis(now_ms, d),
                (WorkItem::TimerFired { fire_at_ms, .. }, None) => *fire_at_ms as i64,
                (_, None) => now_ms,
            };
            let id = next_seq_id();

            match sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(id)
                .bind(instance)
                .bind(&raw)
                .bind(visible_at)
                .bind(now_ms)
                .execute(&pool)
                .await
            {
                Ok(_) => return Ok(()),
                Err(err)
                    if is_pre_dispatch_pool_error(&err)
                        && failover_attempts + 1 < MAX_POOL_FAILOVER_ATTEMPTS =>
                {
                    if let Some(next) =
                        self.next_failover_pool("enqueue_for_orchestrator", &pool, &err)
                    {
                        failover_attempts += 1;
                        pool = next;
                        continue;
                    }
                    return Err(sqlx_to_provider_error("enqueue_for_orchestrator", err));
                }
                Err(err)
                    if (is_duplicate_key_error(&err) || is_tx_abort_conflict(&err))
                        && conflict_attempts + 1 < MAX_TX_RETRIES =>
                {
                    conflict_attempts += 1;
                    let backoff_ms = 2 * (conflict_attempts as u64);
                    debug!(
                        operation = "enqueue_for_orchestrator",
                        attempt = conflict_attempts,
                        backoff_ms,
                        error = %err,
                        "Retrying orchestrator enqueue"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    if let Ok(fresh) = self.pool.resolve_pool() {
                        pool = fresh;
                    }
                }
                Err(err) => return Err(sqlx_to_provider_error("enqueue_for_orchestrator", err)),
            }
        }
    }

    async fn enqueue_for_worker(&self, item: WorkItem) -> Result<(), ProviderError> {
        let (activity_instance, activity_execution_id, activity_id, session_id, tag) = match &item {
            WorkItem::ActivityExecute {
                instance,
                execution_id,
                id,
                session_id,
                tag,
                ..
            } => (
                Some(instance.as_str()),
                Some(*execution_id as i64),
                Some(*id as i64),
                session_id.as_deref(),
                tag.as_deref(),
            ),
            _ => (None, None, None, None, None),
        };

        let raw = serde_json::to_string(&item).map_err(|e| {
            ProviderError::permanent("enqueue_for_worker", format!("Serialization error: {e}"))
        })?;
        let sql = format!(
            "INSERT INTO {} (id, work_item, visible_at, created_at, instance_id, execution_id, activity_id, session_id, tag) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            self.tables.worker_queue
        );

        let mut pool = self.acquire_pool("enqueue_for_worker")?;
        let mut failover_attempts = 0usize;
        let mut conflict_attempts = 0usize;

        loop {
            let now_ms = now_millis();
            let id = next_seq_id();

            match sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(id)
                .bind(&raw)
                .bind(now_ms)
                .bind(now_ms)
                .bind(activity_instance)
                .bind(activity_execution_id)
                .bind(activity_id)
                .bind(session_id)
                .bind(tag)
                .execute(&pool)
                .await
            {
                Ok(_) => return Ok(()),
                Err(err)
                    if is_pre_dispatch_pool_error(&err)
                        && failover_attempts + 1 < MAX_POOL_FAILOVER_ATTEMPTS =>
                {
                    if let Some(next) = self.next_failover_pool("enqueue_for_worker", &pool, &err) {
                        failover_attempts += 1;
                        pool = next;
                        continue;
                    }
                    return Err(sqlx_to_provider_error("enqueue_for_worker", err));
                }
                Err(err)
                    if (is_duplicate_key_error(&err) || is_tx_abort_conflict(&err))
                        && conflict_attempts + 1 < MAX_TX_RETRIES =>
                {
                    conflict_attempts += 1;
                    let backoff_ms = 2 * (conflict_attempts as u64);
                    debug!(
                        operation = "enqueue_for_worker",
                        attempt = conflict_attempts,
                        backoff_ms,
                        error = %err,
                        "Retrying worker enqueue"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    if let Ok(fresh) = self.pool.resolve_pool() {
                        pool = fresh;
                    }
                }
                Err(err) => return Err(sqlx_to_provider_error("enqueue_for_worker", err)),
            }
        }
    }

    async fn fetch_work_item(
        &self,
        lock_timeout: Duration,
        _poll_timeout: Duration,
        session: Option<&SessionFetchConfig>,
        tag_filter: &TagFilter,
    ) -> Result<Option<(WorkItem, String, u32)>, ProviderError> {
        if matches!(tag_filter, TagFilter::None) {
            return Ok(None);
        }

        let (tag_clause, tag_values) = Self::build_tag_clause(tag_filter);
        if tag_clause == "1=0" {
            return Ok(None);
        }
        let batch_limit = self.candidate_batch_size;

        let candidates: Vec<(i64, Option<String>)> = if let Some(cfg) = session {
            let sql = format!(
                "SELECT q.id, q.session_id \
                 FROM {} q \
                 LEFT JOIN {} s ON s.session_id = q.session_id AND s.locked_until > ? \
                 WHERE q.visible_at <= ? \
                   AND (q.lock_token IS NULL OR q.locked_until <= ?) \
                   AND (q.session_id IS NULL OR s.worker_id = ? OR s.session_id IS NULL) \
                   AND ({tag_clause}) \
                 ORDER BY q.visible_at ASC, q.id ASC \
                 LIMIT ?",
                self.tables.worker_queue, self.tables.sessions
            );
            self.run_read("fetch_work_item", |pool| {
                let sql = sql.clone();
                let tag_values = &tag_values;
                async move {
                    let now_ms = now_millis();
                    let mut query = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                        .bind(now_ms)
                        .bind(now_ms)
                        .bind(now_ms)
                        .bind(&cfg.owner_id);
                    for tag in tag_values {
                        query = query.bind(tag.as_str());
                    }
                    query.bind(batch_limit).fetch_all(&pool).await
                }
            })
            .await?
        } else {
            let sql = format!(
                "SELECT q.id, q.session_id \
                 FROM {} q \
                 WHERE q.visible_at <= ? \
                   AND (q.lock_token IS NULL OR q.locked_until <= ?) \
                   AND q.session_id IS NULL \
                   AND ({tag_clause}) \
                 ORDER BY q.visible_at ASC, q.id ASC \
                 LIMIT ?",
                self.tables.worker_queue
            );
            self.run_read("fetch_work_item", |pool| {
                let sql = sql.clone();
                let tag_values = &tag_values;
                async move {
                    let now_ms = now_millis();
                    let mut query = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                        .bind(now_ms)
                        .bind(now_ms);
                    for tag in tag_values {
                        query = query.bind(tag.as_str());
                    }
                    query.bind(batch_limit).fetch_all(&pool).await
                }
            })
            .await?
        };

        for (id, sess_id) in candidates {
            if let Some(claimed) = self
                .try_claim_worker_candidate(id, sess_id.as_deref(), lock_timeout, session)
                .await?
            {
                return Ok(Some(claimed));
            }
        }

        Ok(None)
    }

    async fn ack_work_item(
        &self,
        token: &str,
        completion: Option<WorkItem>,
    ) -> Result<(), ProviderError> {
        let prepared_completion = match &completion {
            Some(comp) => {
                let instance = match comp {
                    WorkItem::ActivityCompleted { instance, .. }
                    | WorkItem::ActivityFailed { instance, .. } => instance.as_str(),
                    _ => {
                        return Err(ProviderError::permanent(
                            "ack_work_item",
                            "Invalid completion type for worker ack",
                        ));
                    }
                };
                let raw = serde_json::to_string(comp).map_err(|e| {
                    ProviderError::permanent("ack_work_item", format!("Serialization error: {e}"))
                })?;
                Some((instance, raw))
            }
            None => None,
        };

        let session_id = self
            .run_tx("ack_work_item", |mut tx| {
                let prepared_completion = prepared_completion.as_ref();
                async move {
                    let find_sql = format!(
                        "SELECT id, session_id, locked_until FROM {} WHERE lock_token = ? FOR UPDATE",
                        self.tables.worker_queue
                    );
                    let row = sqlx::query(sqlx::AssertSqlSafe(find_sql))
                        .bind(token)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;

                    let now_ms = now_millis();
                    let Some(row) = row else {
                        let _ = tx.rollback().await;
                        return Err(TxError::Provider(ProviderError::permanent(
                            "ack_work_item",
                            "Activity was cancelled or lock expired (worker queue row not found)",
                        )));
                    };

                    let id: i64 = row.try_get("id").map_err(TxError::BeforeCommit)?;
                    let session_id: Option<String> =
                        row.try_get("session_id").map_err(TxError::BeforeCommit)?;
                    let locked_until: Option<i64> =
                        row.try_get("locked_until").map_err(TxError::BeforeCommit)?;

                    if locked_until.unwrap_or(0) <= now_ms {
                        let _ = tx.rollback().await;
                        return Err(TxError::Provider(ProviderError::permanent(
                            "ack_work_item",
                            "Activity lock expired before acknowledgement",
                        )));
                    }

                    let del_sql = format!(
                        "DELETE FROM {} WHERE id = ? AND lock_token = ?",
                        self.tables.worker_queue
                    );
                    let del_res = sqlx::query(sqlx::AssertSqlSafe(del_sql))
                        .bind(id)
                        .bind(token)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;

                    if del_res.rows_affected() == 0 {
                        let _ = tx.rollback().await;
                        return Err(TxError::Provider(ProviderError::permanent(
                            "ack_work_item",
                            "Activity was cancelled or lock expired",
                        )));
                    }

                    if let Some((instance, raw)) = prepared_completion {
                        let qid = next_seq_id();
                        let ins_sql = format!(
                            "INSERT INTO {} (id, instance_id, work_item, visible_at, created_at) VALUES (?, ?, ?, ?, ?)",
                            self.tables.orchestrator_queue
                        );
                        sqlx::query(sqlx::AssertSqlSafe(ins_sql))
                            .bind(qid)
                            .bind(*instance)
                            .bind(raw.as_str())
                            .bind(now_ms)
                            .bind(now_ms)
                            .execute(&mut *tx)
                            .await
                            .map_err(|e| {
                                if is_duplicate_key_error(&e) {
                                    TxError::QueueIdCollision(e)
                                } else {
                                    TxError::BeforeCommit(e)
                                }
                            })?;
                    }

                    tx.commit().await.map_err(TxError::Commit)?;
                    Ok(session_id)
                }
            })
            .await?;

        // Best-effort session activity timestamp update AFTER commit so we never invert
        // the `sessions -> worker_queue` transaction lock order.
        if let Some(sid) = session_id {
            self.touch_session_activity(&sid).await;
        }

        Ok(())
    }

    async fn renew_work_item_lock(
        &self,
        token: &str,
        extend_for: Duration,
    ) -> Result<(), ProviderError> {
        let find_sql = format!(
            "SELECT id, session_id, locked_until FROM {} WHERE lock_token = ? LIMIT 1",
            self.tables.worker_queue
        );
        let row: Option<(i64, Option<String>, Option<i64>)> = self
            .run_read("renew_work_item_lock", |pool| {
                let find_sql = find_sql.clone();
                async move {
                    sqlx::query_as(sqlx::AssertSqlSafe(find_sql))
                        .bind(token)
                        .fetch_optional(&pool)
                        .await
                }
            })
            .await?;

        let Some((id, session_id, locked_until)) = row else {
            return Err(ProviderError::permanent(
                "renew_work_item_lock",
                "Lock renewal failed - activity was cancelled or lock expired",
            ));
        };

        let current_until = locked_until.unwrap_or(0);
        let now_ms = now_millis();
        if current_until <= now_ms {
            return Err(ProviderError::permanent(
                "renew_work_item_lock",
                "Lock renewal failed - lock expired",
            ));
        }

        let new_until = current_until.max(offset_millis(now_ms, extend_for));
        let upd_sql = format!(
            "UPDATE {} SET locked_until = GREATEST(locked_until, ?) \
             WHERE id = ? AND lock_token = ? AND locked_until > ?",
            self.tables.worker_queue
        );
        let rows_affected = self
            .run_read("renew_work_item_lock", |pool| {
                let upd_sql = upd_sql.clone();
                async move {
                    let check_now = now_millis();
                    let target_until = new_until.max(offset_millis(check_now, extend_for));
                    sqlx::query(sqlx::AssertSqlSafe(upd_sql))
                        .bind(target_until)
                        .bind(id)
                        .bind(token)
                        .bind(check_now)
                        .execute(&pool)
                        .await
                        .map(|r| r.rows_affected())
                }
            })
            .await?;

        if rows_affected == 0 {
            return Err(ProviderError::permanent(
                "renew_work_item_lock",
                "Lock renewal failed - activity was cancelled or lock expired",
            ));
        }

        if let Some(sid) = session_id {
            self.touch_session_activity(&sid).await;
        }

        Ok(())
    }

    async fn abandon_work_item(
        &self,
        token: &str,
        delay: Option<Duration>,
        ignore_attempt: bool,
    ) -> Result<(), ProviderError> {
        let sql = if ignore_attempt {
            format!(
                "UPDATE {} SET lock_token = NULL, locked_until = NULL, visible_at = ?, \
                 attempt_count = IF(attempt_count > 0, attempt_count - 1, 0) \
                 WHERE lock_token = ?",
                self.tables.worker_queue
            )
        } else {
            format!(
                "UPDATE {} SET lock_token = NULL, locked_until = NULL, visible_at = ? \
                 WHERE lock_token = ?",
                self.tables.worker_queue
            )
        };

        let mut pool = self.acquire_pool("abandon_work_item")?;
        let mut failover_attempts = 0usize;
        let mut conflict_attempts = 0usize;

        let rows_affected = loop {
            let now_ms = now_millis();
            let visible_at = match delay {
                Some(d) => offset_millis(now_ms, d),
                None => now_ms,
            };
            match sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(visible_at)
                .bind(token)
                .execute(&pool)
                .await
            {
                Ok(res) => break res.rows_affected(),
                Err(err)
                    if is_pre_dispatch_pool_error(&err)
                        && failover_attempts + 1 < MAX_POOL_FAILOVER_ATTEMPTS =>
                {
                    if let Some(next) = self.next_failover_pool("abandon_work_item", &pool, &err) {
                        failover_attempts += 1;
                        pool = next;
                        continue;
                    }
                    return Err(sqlx_to_provider_error("abandon_work_item", err));
                }
                Err(err)
                    if is_tx_abort_conflict(&err) && conflict_attempts + 1 < MAX_TX_RETRIES =>
                {
                    conflict_attempts += 1;
                    let backoff_ms = 2 * (conflict_attempts as u64);
                    debug!(
                        operation = "abandon_work_item",
                        attempt = conflict_attempts,
                        backoff_ms,
                        error = %err,
                        "Retrying worker abandon after transient conflict"
                    );
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    if let Ok(fresh) = self.pool.resolve_pool() {
                        pool = fresh;
                    }
                }
                Err(err) => return Err(sqlx_to_provider_error("abandon_work_item", err)),
            }
        };

        if rows_affected == 0 {
            return Err(ProviderError::permanent(
                "abandon_work_item",
                "Invalid lock token or already acked",
            ));
        }

        Ok(())
    }

    async fn renew_session_lock(
        &self,
        owner_ids: &[&str],
        extend_for: Duration,
        idle_timeout: Duration,
    ) -> Result<usize, ProviderError> {
        if owner_ids.is_empty() {
            return Ok(0);
        }

        let idle_ms = idle_timeout.as_millis().min(i64::MAX as u128) as i64;
        let mut total_renewed = 0usize;

        for chunk in owner_ids.chunks(MAX_IN_CLAUSE_ITEMS) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let sql = format!(
                "UPDATE {} SET locked_until = GREATEST(locked_until, ?) \
                 WHERE worker_id IN ({placeholders}) \
                   AND locked_until > ? \
                   AND last_activity_at > ?",
                self.tables.sessions
            );
            let renewed = self
                .run_read("renew_session_lock", |pool| {
                    let sql = sql.clone();
                    async move {
                        let now_ms = now_millis();
                        let locked_until = offset_millis(now_ms, extend_for);
                        let idle_cutoff = now_ms.saturating_sub(idle_ms);
                        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(locked_until);
                        for owner in chunk {
                            query = query.bind(*owner);
                        }
                        query
                            .bind(now_ms)
                            .bind(idle_cutoff)
                            .execute(&pool)
                            .await
                            .map(|r| r.rows_affected() as usize)
                    }
                })
                .await?;
            total_renewed += renewed;
        }

        Ok(total_renewed)
    }

    async fn cleanup_orphaned_sessions(
        &self,
        _idle_timeout: Duration,
    ) -> Result<usize, ProviderError> {
        let sql = format!(
            "DELETE s FROM {} s \
             LEFT JOIN {} wq ON wq.session_id = s.session_id \
             WHERE s.locked_until < ? AND wq.id IS NULL",
            self.tables.sessions, self.tables.worker_queue
        );

        self.run_read("cleanup_orphaned_sessions", |pool| {
            let sql = sql.clone();
            async move {
                let now_ms = now_millis();
                sqlx::query(sqlx::AssertSqlSafe(sql))
                    .bind(now_ms)
                    .execute(&pool)
                    .await
                    .map(|r| r.rows_affected() as usize)
            }
        })
        .await
    }

    fn as_management_capability(&self) -> Option<&dyn ProviderAdmin> {
        Some(self as &dyn ProviderAdmin)
    }

    async fn get_custom_status(
        &self,
        instance: &str,
        last_seen_version: u64,
    ) -> Result<Option<(Option<String>, u64)>, ProviderError> {
        let sql = format!(
            "SELECT custom_status, custom_status_version FROM {} \
             WHERE instance_id = ? AND custom_status_version > ?",
            self.tables.instances
        );
        let row: Option<(Option<String>, i64)> = self
            .run_read("get_custom_status", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query_as(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .bind(last_seen_version as i64)
                        .fetch_optional(&pool)
                        .await
                }
            })
            .await?;

        Ok(row.map(|(status, ver)| (status, ver.max(0) as u64)))
    }

    async fn get_kv_value(
        &self,
        instance: &str,
        key: &str,
    ) -> Result<Option<String>, ProviderError> {
        let sql = format!(
            "SELECT value FROM (\
                 SELECT value, 0 AS priority FROM {} WHERE instance_id = ? AND kv_key = ? \
                 UNION ALL \
                 SELECT value, 1 AS priority FROM {} WHERE instance_id = ? AND kv_key = ?\
             ) candidates ORDER BY priority LIMIT 1",
            self.tables.kv_delta, self.tables.kv_store
        );
        let value: Option<Option<String>> = self
            .run_read("get_kv_value", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query_scalar::<_, Option<String>>(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .bind(key)
                        .bind(instance)
                        .bind(key)
                        .fetch_optional(&pool)
                        .await
                }
            })
            .await?;
        Ok(value.flatten())
    }

    async fn get_kv_all_values(
        &self,
        instance: &str,
    ) -> Result<HashMap<String, String>, ProviderError> {
        let sql = self.effective_kv_sql("v.kv_key, v.value");
        let rows: Vec<(String, String)> = self
            .run_read("get_kv_all_values", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query_as(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .bind(instance)
                        .fetch_all(&pool)
                        .await
                }
            })
            .await?;
        Ok(rows.into_iter().collect())
    }

    async fn get_instance_stats(
        &self,
        instance: &str,
    ) -> Result<Option<SystemStats>, ProviderError> {
        let kv_bytes = self.effective_kv_sql("OCTET_LENGTH(v.value) AS bytes");
        let sql = format!(
            "SELECT hist.event_count, hist.history_bytes, hist.first_event, kv.key_count, kv.value_bytes \
             FROM (\
                 SELECT COUNT(h.event_id) AS event_count, \
                        CAST(COALESCE(SUM(OCTET_LENGTH(h.event_data)), 0) AS SIGNED) AS history_bytes, \
                        MAX(CASE WHEN h.event_id = 1 THEN h.event_data END) AS first_event \
                 FROM {} i LEFT JOIN {} h ON h.instance_id = i.instance_id AND h.execution_id = i.current_execution_id \
                 WHERE i.instance_id = ? GROUP BY i.instance_id\
             ) hist CROSS JOIN (\
                 SELECT COUNT(*) AS key_count, CAST(COALESCE(SUM(bytes), 0) AS SIGNED) AS value_bytes \
                 FROM ({kv_bytes}) live_keys\
             ) kv",
            self.tables.instances, self.tables.history
        );
        let Some(row) = self
            .run_read("get_instance_stats", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .bind(instance)
                        .bind(instance)
                        .fetch_optional(&pool)
                        .await
                }
            })
            .await?
        else {
            return Ok(None);
        };

        let error = |e| sqlx_to_provider_error("get_instance_stats", e);
        let history_event_count: i64 = row.try_get("event_count").map_err(error)?;
        let history_size_bytes: i64 = row.try_get("history_bytes").map_err(error)?;
        let kv_user_key_count: i64 = row.try_get("key_count").map_err(error)?;
        let kv_total_value_bytes: i64 = row.try_get("value_bytes").map_err(error)?;
        let first_event: Option<String> = row.try_get("first_event").map_err(error)?;
        let queue_pending_count = match first_event {
            Some(raw) => {
                let event: Event = serde_json::from_str(&raw).map_err(|e| {
                    ProviderError::permanent(
                        "get_instance_stats",
                        format!("Failed to deserialize OrchestrationStarted event: {e}"),
                    )
                })?;
                match event.kind {
                    EventKind::OrchestrationStarted {
                        carry_forward_events: Some(ref events),
                        ..
                    } => events.len() as u64,
                    _ => 0,
                }
            }
            None => 0,
        };

        Ok(Some(SystemStats {
            history_event_count: history_event_count.max(0) as u64,
            history_size_bytes: history_size_bytes.max(0) as u64,
            queue_pending_count,
            kv_user_key_count: kv_user_key_count.max(0) as u64,
            kv_total_value_bytes: kv_total_value_bytes.max(0) as u64,
        }))
    }
}

impl<P: PoolResolver> MysqlProvider<P> {
    #[allow(clippy::too_many_arguments)]
    async fn ack_orchestration_item_once(
        &self,
        mut tx: Transaction<'static, MySql>,
        lock_token: &str,
        execution_id: u64,
        history_delta: &[Event],
        worker_items: &[WorkItem],
        orchestrator_items: &[WorkItem],
        metadata: &ExecutionMetadata,
        cancelled_activities: &[ScheduledActivityIdentifier],
    ) -> Result<(), TxError> {
        let Some((instance_id, locked_until)) = self
            .lock_orchestration_lease(&mut tx, lock_token)
            .await
            .map_err(TxError::BeforeCommit)?
        else {
            let _ = tx.rollback().await;
            return Err(TxError::Provider(ProviderError::permanent(
                "ack_orchestration_item",
                "Invalid lock token",
            )));
        };
        let instance_id = instance_id.as_str();
        let now_ms = now_millis();
        if locked_until <= now_ms {
            let _ = tx.rollback().await;
            return Err(TxError::Provider(ProviderError::permanent(
                "ack_orchestration_item",
                "Instance lock expired",
            )));
        }

        // Step 2: Delete consumed orchestrator_queue messages tagged with our lock_token.
        let del_q_sql = format!(
            "DELETE FROM {} WHERE instance_id = ? AND lock_token = ?",
            self.tables.orchestrator_queue
        );
        sqlx::query(sqlx::AssertSqlSafe(del_q_sql.as_str()))
            .bind(instance_id)
            .bind(lock_token)
            .execute(&mut *tx)
            .await
            .map_err(TxError::BeforeCommit)?;

        // Step 3: Create or update instance metadata when provided by runtime.
        if let Some(name) = &metadata.orchestration_name {
            let seq = next_seq_id();
            let upsert_inst_sql = format!(
                "INSERT INTO {} \
                 (instance_id, orchestration_name, orchestration_version, current_execution_id, created_at, updated_at, seq_id, parent_instance_id) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                 orchestration_name = ?, \
                 orchestration_version = COALESCE(?, orchestration_version), \
                 current_execution_id = GREATEST(current_execution_id, ?), \
                 updated_at = ?",
                self.tables.instances
            );
            sqlx::query(sqlx::AssertSqlSafe(upsert_inst_sql.as_str()))
                .bind(instance_id)
                .bind(name)
                .bind(metadata.orchestration_version.as_deref())
                .bind(execution_id as i64)
                .bind(now_ms)
                .bind(now_ms)
                .bind(seq)
                .bind(metadata.parent_instance_id.as_deref())
                .bind(name)
                .bind(metadata.orchestration_version.as_deref())
                .bind(execution_id as i64)
                .bind(now_ms)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;
        } else {
            let bump_inst_sql = format!(
                "UPDATE {} SET current_execution_id = GREATEST(current_execution_id, ?), updated_at = ? WHERE instance_id = ?",
                self.tables.instances
            );
            sqlx::query(sqlx::AssertSqlSafe(bump_inst_sql.as_str()))
                .bind(execution_id as i64)
                .bind(now_ms)
                .bind(instance_id)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;
        }

        // Step 4: Idempotently ensure execution row exists without overwriting existing status.
        let ensure_exec_sql = format!(
            "INSERT INTO {} (instance_id, execution_id, status, started_at) \
             VALUES (?, ?, 'Running', ?) \
             ON DUPLICATE KEY UPDATE instance_id = instance_id",
            self.tables.executions
        );
        sqlx::query(sqlx::AssertSqlSafe(ensure_exec_sql.as_str()))
            .bind(instance_id)
            .bind(execution_id as i64)
            .bind(now_ms)
            .execute(&mut *tx)
            .await
            .map_err(TxError::BeforeCommit)?;

        if let Some(pinned) = &metadata.pinned_duroxide_version {
            let pin_sql = format!(
                "UPDATE {} SET duroxide_version_major = ?, duroxide_version_minor = ?, duroxide_version_patch = ? \
                 WHERE instance_id = ? AND execution_id = ?",
                self.tables.executions
            );
            sqlx::query(sqlx::AssertSqlSafe(pin_sql.as_str()))
                .bind(pinned.major as i64)
                .bind(pinned.minor as i64)
                .bind(pinned.patch as i64)
                .bind(instance_id)
                .bind(execution_id as i64)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;
        }

        // Step 5: Append history_delta events (duplicate event_id fails & rolls back entire turn).
        let packet_limit = packet_limit(
            &mut tx,
            history_delta
                .len()
                .max(worker_items.len())
                .max(orchestrator_items.len()),
        )
        .await
        .map_err(TxError::BeforeCommit)?;
        self.append_history_in_tx(
            &mut tx,
            instance_id,
            execution_id,
            history_delta,
            packet_limit,
            "ack_orchestration_item",
        )
        .await?;

        // Step 6: Update execution status/output when provided in metadata.
        if let Some(status) = &metadata.status {
            let is_terminal =
                status == "Completed" || status == "Failed" || status == "ContinuedAsNew";
            if is_terminal {
                let status_sql = format!(
                    "UPDATE {} SET status = ?, output = ?, completed_at = ? \
                     WHERE instance_id = ? AND execution_id = ?",
                    self.tables.executions
                );
                sqlx::query(sqlx::AssertSqlSafe(status_sql.as_str()))
                    .bind(status)
                    .bind(metadata.output.as_deref())
                    .bind(now_ms)
                    .bind(instance_id)
                    .bind(execution_id as i64)
                    .execute(&mut *tx)
                    .await
                    .map_err(TxError::BeforeCommit)?;
            } else {
                let status_sql = format!(
                    "UPDATE {} SET status = ?, output = ? \
                     WHERE instance_id = ? AND execution_id = ?",
                    self.tables.executions
                );
                sqlx::query(sqlx::AssertSqlSafe(status_sql.as_str()))
                    .bind(status)
                    .bind(metadata.output.as_deref())
                    .bind(instance_id)
                    .bind(execution_id as i64)
                    .execute(&mut *tx)
                    .await
                    .map_err(TxError::BeforeCommit)?;
            }
        }

        // Step 7: Materialize custom_status updates from history_delta.
        let custom_status_from_delta = history_delta.iter().rev().find_map(|e| match &e.kind {
            EventKind::CustomStatusUpdated { status } => Some(status.clone()),
            _ => None,
        });
        match custom_status_from_delta {
            Some(Some(cs)) => {
                let cs_sql = format!(
                    "UPDATE {} SET custom_status = ?, custom_status_version = custom_status_version + 1, updated_at = ? \
                     WHERE instance_id = ?",
                    self.tables.instances
                );
                sqlx::query(sqlx::AssertSqlSafe(cs_sql.as_str()))
                    .bind(cs)
                    .bind(now_ms)
                    .bind(instance_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(TxError::BeforeCommit)?;
            }
            Some(None) => {
                let cs_sql = format!(
                    "UPDATE {} SET custom_status = NULL, custom_status_version = custom_status_version + 1, updated_at = ? \
                     WHERE instance_id = ?",
                    self.tables.instances
                );
                sqlx::query(sqlx::AssertSqlSafe(cs_sql.as_str()))
                    .bind(now_ms)
                    .bind(instance_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(TxError::BeforeCommit)?;
            }
            None => {}
        }

        // Step 8: Materialize KV mutations into kv_delta, then merge into kv_store on terminal turn.
        for event in history_delta {
            match &event.kind {
                EventKind::KeyValueSet {
                    key,
                    value,
                    last_updated_at_ms,
                } => {
                    let kv_sql = format!(
                        "INSERT INTO {} (instance_id, kv_key, value, last_updated_at_ms) \
                         VALUES (?, ?, ?, ?) \
                         ON DUPLICATE KEY UPDATE value = ?, last_updated_at_ms = ?",
                        self.tables.kv_delta
                    );
                    let ts = *last_updated_at_ms as i64;
                    sqlx::query(sqlx::AssertSqlSafe(kv_sql.as_str()))
                        .bind(instance_id)
                        .bind(key)
                        .bind(value)
                        .bind(ts)
                        .bind(value)
                        .bind(ts)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                }
                EventKind::KeyValueCleared { key } => {
                    let kv_sql = format!(
                        "INSERT INTO {} (instance_id, kv_key, value, last_updated_at_ms) \
                         VALUES (?, ?, NULL, ?) \
                         ON DUPLICATE KEY UPDATE value = NULL, last_updated_at_ms = ?",
                        self.tables.kv_delta
                    );
                    sqlx::query(sqlx::AssertSqlSafe(kv_sql.as_str()))
                        .bind(instance_id)
                        .bind(key)
                        .bind(now_ms)
                        .bind(now_ms)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                }
                EventKind::KeyValuesCleared => {
                    let upd_delta_sql = format!(
                        "UPDATE {} SET value = NULL, last_updated_at_ms = ? WHERE instance_id = ?",
                        self.tables.kv_delta
                    );
                    sqlx::query(sqlx::AssertSqlSafe(upd_delta_sql.as_str()))
                        .bind(now_ms)
                        .bind(instance_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;

                    let tombstones = format!(
                        "INSERT INTO {} (instance_id, kv_key, value, last_updated_at_ms) \
                         SELECT s.instance_id, s.kv_key, NULL, ? FROM {} s WHERE s.instance_id = ? \
                         ON DUPLICATE KEY UPDATE value = NULL, last_updated_at_ms = ?",
                        self.tables.kv_delta, self.tables.kv_store
                    );
                    sqlx::query(sqlx::AssertSqlSafe(tombstones))
                        .bind(now_ms)
                        .bind(instance_id)
                        .bind(now_ms)
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                }
                _ => {}
            }
        }

        let is_terminal = metadata
            .status
            .as_deref()
            .is_some_and(|s| s == "Completed" || s == "ContinuedAsNew" || s == "Failed");
        if is_terminal {
            let upsert = format!(
                "INSERT INTO {} (instance_id, kv_key, value, last_updated_at_ms) \
                 SELECT d.instance_id, d.kv_key, d.value, d.last_updated_at_ms FROM {} d \
                 WHERE d.instance_id = ? AND d.value IS NOT NULL \
                 ON DUPLICATE KEY UPDATE value = d.value, last_updated_at_ms = d.last_updated_at_ms",
                self.tables.kv_store, self.tables.kv_delta
            );
            sqlx::query(sqlx::AssertSqlSafe(upsert))
                .bind(instance_id)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;

            let delete = format!(
                "DELETE s FROM {} s JOIN {} d \
                 ON d.instance_id = s.instance_id AND d.kv_key = s.kv_key \
                 WHERE d.instance_id = ? AND d.value IS NULL",
                self.tables.kv_store, self.tables.kv_delta
            );
            sqlx::query(sqlx::AssertSqlSafe(delete))
                .bind(instance_id)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;

            let clear_delta_sql =
                format!("DELETE FROM {} WHERE instance_id = ?", self.tables.kv_delta);
            sqlx::query(sqlx::AssertSqlSafe(clear_delta_sql.as_str()))
                .bind(instance_id)
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;
        }

        let queue_write_error = |err| {
            if is_duplicate_key_error(&err) {
                TxError::QueueIdCollision(err)
            } else {
                TxError::BeforeCommit(err)
            }
        };

        // Step 9: Enqueue worker_items BEFORE deleting cancelled_activities (critical ordering).
        if !worker_items.is_empty() {
            let mut batch = InsertBatch::new(
                format!(
                    "INSERT INTO {} (id, work_item, visible_at, created_at, instance_id, execution_id, activity_id, session_id, tag) VALUES ",
                    self.tables.worker_queue
                ),
                packet_limit,
            );
            for item in worker_items {
                let (act_inst, act_exec, act_id, sess_id, tag) = match item {
                    WorkItem::ActivityExecute {
                        instance,
                        execution_id,
                        id,
                        session_id,
                        tag,
                        ..
                    } => (
                        Some(instance.as_str()),
                        Some(*execution_id as i64),
                        Some(*id as i64),
                        session_id.as_deref(),
                        tag.as_deref(),
                    ),
                    _ => (None, None, None, None, None),
                };
                let raw = serde_json::to_string(item).map_err(|e| {
                    TxError::Provider(ProviderError::permanent(
                        "ack_orchestration_item",
                        format!("Serialization error: {e}"),
                    ))
                })?;
                let bytes = raw.len()
                    + act_inst.map_or(0, str::len)
                    + sess_id.map_or(0, str::len)
                    + tag.map_or(0, str::len);
                batch
                    .push(&mut tx, bytes, |mut row| {
                        row.push_bind(next_seq_id())
                            .push_bind(raw)
                            .push_bind(now_ms)
                            .push_bind(now_ms)
                            .push_bind(act_inst)
                            .push_bind(act_exec)
                            .push_bind(act_id)
                            .push_bind(sess_id)
                            .push_bind(tag);
                    })
                    .await
                    .map_err(queue_write_error)?;
            }
            batch.flush(&mut tx).await.map_err(queue_write_error)?;
        }

        // Step 10: Delete cancelled_activities via multi-column tuple IN clause.
        for activities in cancelled_activities.chunks(MAX_BATCH_ROWS) {
            let tuples = vec!["(?, ?, ?)"; activities.len()].join(", ");
            let cancel_sql = format!(
                "DELETE FROM {} WHERE (instance_id, execution_id, activity_id) IN ({tuples})",
                self.tables.worker_queue
            );
            let mut query = sqlx::query(sqlx::AssertSqlSafe(cancel_sql.as_str()));
            for act in activities {
                query = query
                    .bind(&act.instance)
                    .bind(act.execution_id as i64)
                    .bind(act.activity_id as i64);
            }
            query
                .execute(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;
        }

        // Step 11: Enqueue follow-up orchestrator_items.
        if !orchestrator_items.is_empty() {
            let mut batch = InsertBatch::new(
                format!(
                    "INSERT INTO {} (id, instance_id, work_item, visible_at, created_at) VALUES ",
                    self.tables.orchestrator_queue
                ),
                packet_limit,
            );
            for item in orchestrator_items {
                let Some(target_instance) = MysqlProvider::extract_orchestrator_instance(item)
                else {
                    continue;
                };
                let raw = serde_json::to_string(item).map_err(|e| {
                    TxError::Provider(ProviderError::permanent(
                        "ack_orchestration_item",
                        format!("Serialization error: {e}"),
                    ))
                })?;
                let visible_at = match item {
                    WorkItem::TimerFired { fire_at_ms, .. } => *fire_at_ms as i64,
                    _ => now_ms,
                };
                batch
                    .push(&mut tx, target_instance.len() + raw.len(), |mut row| {
                        row.push_bind(next_seq_id())
                            .push_bind(target_instance)
                            .push_bind(raw)
                            .push_bind(visible_at)
                            .push_bind(now_ms);
                    })
                    .await
                    .map_err(queue_write_error)?;
            }
            batch.flush(&mut tx).await.map_err(queue_write_error)?;
        }

        // Step 12: Re-verify lease did not expire during turn commit and delete lock row.
        let final_now = now_millis();
        let del_lock_sql = format!(
            "DELETE FROM {} WHERE instance_id = ? AND lock_token = ? AND locked_until > ?",
            self.tables.instance_locks
        );
        let del_lock = sqlx::query(sqlx::AssertSqlSafe(del_lock_sql.as_str()))
            .bind(instance_id)
            .bind(lock_token)
            .bind(final_now)
            .execute(&mut *tx)
            .await
            .map_err(TxError::BeforeCommit)?;

        if del_lock.rows_affected() == 0 {
            let _ = tx.rollback().await;
            return Err(TxError::Provider(ProviderError::permanent(
                "ack_orchestration_item",
                "Instance lock expired",
            )));
        }

        tx.commit().await.map_err(TxError::Commit)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[tokio::test]
    async fn from_pool_fn_resolves_pool_per_call_and_surfaces_retryable_errors()
    -> Result<(), Box<dyn std::error::Error>> {
        let closed_pool = MySqlPool::connect_lazy("mysql://localhost:1/duroxide")?;
        closed_pool.close().await;

        let current: Arc<Mutex<Option<MySqlPool>>> = Arc::new(Mutex::new(None));
        let calls = Arc::new(AtomicUsize::new(0));
        let current_for_fn = Arc::clone(&current);
        let calls_for_fn = Arc::clone(&calls);

        let provider = MysqlProvider::from_pool_fn(
            move || -> Result<MySqlPool, &'static str> {
                calls_for_fn.fetch_add(1, Ordering::SeqCst);
                current_for_fn
                    .lock()
                    .map_err(|_| "poisoned")?
                    .clone()
                    .ok_or("no live pool")
            },
            "dx_",
            false,
        )
        .await?;

        assert_eq!(provider.table_prefix(), "dx_");
        assert_eq!(provider.candidate_batch_size, DEFAULT_CANDIDATE_BATCH_SIZE);
        assert_eq!(
            provider
                .clone()
                .with_candidate_batch_size(0)
                .candidate_batch_size,
            1
        );
        assert_eq!(
            provider
                .clone()
                .with_candidate_batch_size(128)
                .candidate_batch_size,
            64
        );
        assert_eq!(provider.name(), "mysql-tidb");
        assert!(format!("{provider:?}").contains("FnPoolResolver"));
        let cloned = provider.clone();
        let Some(admin) = cloned.as_management_capability() else {
            panic!("expected management capability");
        };

        let Err(orch_err) = provider
            .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, None)
            .await
        else {
            panic!("expected error when resolver has no pool");
        };
        assert!(orch_err.is_retryable(), "{orch_err}");
        assert_eq!(orch_err.operation, "fetch_orchestration_item");
        assert!(orch_err.message.contains("no live pool"), "{orch_err}");

        let Err(work_err) = provider
            .fetch_work_item(
                Duration::from_secs(30),
                Duration::ZERO,
                None,
                &TagFilter::DefaultOnly,
            )
            .await
        else {
            panic!("expected error when resolver has no pool");
        };
        assert!(work_err.is_retryable(), "{work_err}");
        assert_eq!(work_err.operation, "fetch_work_item");

        let Err(admin_err) = admin.get_queue_depths().await else {
            panic!("expected admin error when resolver has no pool");
        };
        assert!(admin_err.is_retryable(), "{admin_err}");
        assert_eq!(admin_err.operation, "get_queue_depths");
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // Swap in a closed pool: both Provider and ProviderAdmin must now hit the new pool,
        // probe once for failover, recognize the same pool was returned, and fail fast.
        if let Ok(mut guard) = current.lock() {
            *guard = Some(closed_pool.clone());
        }
        assert!(!closed_pool.supports_failover());
        assert!(provider.resolve_pool().is_ok());

        let Err(read_err) = provider.read("inst-1").await else {
            panic!("expected closed-pool error on read");
        };
        assert!(read_err.is_retryable(), "{read_err}");
        assert!(read_err.message.contains("closed pool"), "{read_err}");

        let Err(admin_closed_err) = admin.get_queue_depths().await else {
            panic!("expected closed-pool error on get_queue_depths");
        };
        assert!(admin_closed_err.is_retryable(), "{admin_closed_err}");
        assert!(
            admin_closed_err.message.contains("closed pool"),
            "{admin_closed_err}"
        );

        // Removing the pool proves the provider never cached the previous pool clone.
        if let Ok(mut guard) = current.lock() {
            *guard = None;
        }
        let Err(removed_err) = provider.read("inst-1").await else {
            panic!("expected resolver error after pool removal");
        };
        assert!(removed_err.is_retryable(), "{removed_err}");
        assert!(
            removed_err.message.contains("no live pool"),
            "{removed_err}"
        );
        // 3 initial None calls + 1 resolve_pool + 2 (acquire + 1 failover probe) on read
        // + 2 (acquire + 1 failover probe) on get_queue_depths + 1 final None call = 9.
        assert_eq!(calls.load(Ordering::SeqCst), 9);

        Ok(())
    }

    #[test]
    fn empty_tag_filters_render_valid_sql() {
        let empty = std::collections::HashSet::new();
        assert_eq!(
            MysqlProvider::<MySqlPool>::build_tag_clause(&TagFilter::Tags(empty.clone())),
            ("1=0".to_string(), Vec::new())
        );
        assert_eq!(
            MysqlProvider::<MySqlPool>::build_tag_clause(&TagFilter::DefaultAnd(empty)),
            ("q.tag IS NULL".to_string(), Vec::new())
        );
    }

    #[tokio::test]
    async fn from_pool_fn_validates_prefix_and_migration_resolver_errors() {
        let bad_prefix = MysqlProvider::from_pool_fn(
            || -> Result<MySqlPool, &'static str> { Err("unused") },
            "bad-prefix!",
            false,
        )
        .await;
        assert!(matches!(bad_prefix, Err(InitError::InvalidConfig(_))));

        let migrate_err = MysqlProvider::from_pool_fn(
            || -> Result<MySqlPool, &'static str> { Err("resolver unavailable") },
            "dx_",
            true,
        )
        .await;
        match migrate_err {
            Err(InitError::InvalidConfig(msg)) => {
                assert!(msg.contains("resolver unavailable"), "{msg}");
            }
            other => panic!("expected InvalidConfig on auto_migrate resolver failure: {other:?}"),
        }
    }
}
