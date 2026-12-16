//! [`duroxide::providers::ProviderAdmin`] management, deletion, and pruning operations.

use std::collections::{HashMap, HashSet};

use duroxide::Event;
use duroxide::providers::{
    DeleteInstanceResult, ExecutionInfo, InstanceFilter, InstanceInfo, InstanceTree, ProviderAdmin,
    ProviderError, PruneOptions, PruneResult, QueueDepths, SystemMetrics,
};
use sqlx::Row;

use crate::error::sqlx_to_provider_error;
use crate::provider::{MAX_IN_CLAUSE_ITEMS, MysqlProvider, PoolResolver, TxError};

const DEFAULT_BULK_LIMIT: u32 = 1_000;

#[derive(Clone, Copy)]
pub(crate) enum DeleteMode<'a> {
    Force,
    RequireTerminal,
    Bulk {
        root: &'a str,
        completed_before: Option<u64>,
    },
}

impl DeleteMode<'_> {
    pub(crate) fn from_force(force: bool) -> Self {
        if force {
            Self::Force
        } else {
            Self::RequireTerminal
        }
    }

    pub(crate) fn allows(
        self,
        id: &str,
        status: Option<&str>,
        parent: Option<&str>,
        completed_at: Option<i64>,
        tree: &HashSet<&str>,
    ) -> Result<bool, ProviderError> {
        // ContinueAsNew ends an execution, but the instance still has a successor to run.
        let terminal = matches!(status, Some("Completed" | "Failed"));
        match self {
            Self::Force => Ok(true),
            Self::RequireTerminal if terminal => Ok(true),
            Self::RequireTerminal => Err(ProviderError::permanent(
                "delete_instances_atomic",
                format!(
                    "Instance {id} is still running. Use force=true to delete anyway, or cancel first."
                ),
            )),
            Self::Bulk {
                root,
                completed_before,
            } if id == root => Ok(terminal
                && parent.is_none()
                && completed_before.is_none_or(|cutoff| {
                    completed_at.is_some_and(|at| i128::from(at) < i128::from(cutoff))
                })),
            Self::Bulk { .. } => Ok(terminal && parent.is_some_and(|p| tree.contains(p))),
        }
    }
}

impl<P: PoolResolver> MysqlProvider<P> {
    async fn select_bulk_instance_ids(
        &self,
        operation: &'static str,
        only_terminal_roots: bool,
        filter: &InstanceFilter,
    ) -> Result<Vec<String>, ProviderError> {
        let limit = filter.limit.unwrap_or(DEFAULT_BULK_LIMIT);
        if limit == 0 {
            return Ok(Vec::new());
        }

        let base_where = if only_terminal_roots {
            "WHERE i.parent_instance_id IS NULL \
               AND e.status IN ('Completed', 'Failed')"
        } else {
            "WHERE 1=1"
        };

        let Some(ref raw_ids) = filter.instance_ids else {
            let mut sql = format!(
                "SELECT i.instance_id \
                 FROM {} i \
                 LEFT JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id \
                 {base_where}",
                self.tables.instances, self.tables.executions
            );
            if filter.completed_before.is_some() {
                sql.push_str(" AND e.completed_at < ?");
            }
            sql.push_str(" ORDER BY i.created_at ASC, i.seq_id ASC LIMIT ?");

            return self
                .run_read(operation, |pool| {
                    let sql = sql.clone();
                    async move {
                        let mut query = sqlx::query_scalar(sqlx::AssertSqlSafe(sql));
                        if let Some(cb) = filter.completed_before {
                            query = query.bind(cb as i64);
                        }
                        query.bind(limit).fetch_all(&pool).await
                    }
                })
                .await;
        };

        if raw_ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut unique_ids: Vec<&str> = raw_ids.iter().map(String::as_str).collect();
        unique_ids.sort_unstable();
        unique_ids.dedup();

        // Single chunk fast path: preserves exact DB ordering without extra Rust sort.
        if unique_ids.len() <= MAX_IN_CLAUSE_ITEMS {
            let placeholders = vec!["?"; unique_ids.len()].join(", ");
            let mut sql = format!(
                "SELECT i.instance_id \
                 FROM {} i \
                 LEFT JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id \
                 {base_where} AND i.instance_id IN ({placeholders})",
                self.tables.instances, self.tables.executions
            );
            if filter.completed_before.is_some() {
                sql.push_str(" AND e.completed_at < ?");
            }
            sql.push_str(" ORDER BY i.created_at ASC, i.seq_id ASC LIMIT ?");

            return self
                .run_read(operation, |pool| {
                    let sql = sql.clone();
                    let unique_ids = &unique_ids;
                    async move {
                        let mut query = sqlx::query_scalar(sqlx::AssertSqlSafe(sql));
                        for id in unique_ids {
                            query = query.bind(*id);
                        }
                        if let Some(cb) = filter.completed_before {
                            query = query.bind(cb as i64);
                        }
                        query.bind(limit).fetch_all(&pool).await
                    }
                })
                .await;
        }

        // Chunked path: stay well under MySQL's 65,535 bind-parameter ceiling while
        // preserving global `(created_at ASC, seq_id ASC)` order and `limit`.
        let mut ranked: Vec<(i64, i64, String)> = Vec::new();
        for chunk in unique_ids.chunks(MAX_IN_CLAUSE_ITEMS) {
            let placeholders = vec!["?"; chunk.len()].join(", ");
            let mut sql = format!(
                "SELECT i.created_at, i.seq_id, i.instance_id \
                 FROM {} i \
                 LEFT JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id \
                 {base_where} AND i.instance_id IN ({placeholders})",
                self.tables.instances, self.tables.executions
            );
            if filter.completed_before.is_some() {
                sql.push_str(" AND e.completed_at < ?");
            }
            sql.push_str(" ORDER BY i.created_at ASC, i.seq_id ASC LIMIT ?");

            let rows: Vec<(i64, i64, String)> = self
                .run_read(operation, |pool| {
                    let sql = sql.clone();
                    async move {
                        let mut query = sqlx::query_as(sqlx::AssertSqlSafe(sql));
                        for id in chunk {
                            query = query.bind(*id);
                        }
                        if let Some(cb) = filter.completed_before {
                            query = query.bind(cb as i64);
                        }
                        query.bind(limit).fetch_all(&pool).await
                    }
                })
                .await?;
            ranked.extend(rows);
            if ranked.len() > (limit as usize).saturating_mul(2) {
                ranked.sort_unstable_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
                ranked.truncate(limit as usize);
            }
        }

        ranked.sort_unstable_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
        ranked.truncate(limit as usize);
        Ok(ranked.into_iter().map(|(_, _, id)| id).collect())
    }

    async fn prune_executions_inner(
        &self,
        instance_id: &str,
        options: &PruneOptions,
        ignore_missing: bool,
    ) -> Result<PruneResult, ProviderError> {
        self.run_tx("prune_executions", |mut tx| async move {
            let inst_sql = format!(
                "SELECT current_execution_id FROM {} WHERE instance_id = ? FOR UPDATE",
                self.tables.instances
            );
            let Some(inst_row) = sqlx::query(sqlx::AssertSqlSafe(inst_sql))
                .bind(instance_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?
            else {
                let _ = tx.rollback().await;
                if ignore_missing {
                    return Ok(PruneResult::default());
                }
                return Err(TxError::Provider(ProviderError::permanent(
                    "prune_executions",
                    format!("Instance {instance_id} not found"),
                )));
            };

            let current_exec_id: i64 = inst_row
                .try_get("current_execution_id")
                .map_err(TxError::BeforeCommit)?;

            // Fetch all executions ordered newest-first and select prune targets in Rust
            // (avoids MySQL's `LIMIT & IN/ALL/ANY/SOME subquery` restriction).
            let execs_sql = format!(
                "SELECT execution_id, status, completed_at FROM {} \
                 WHERE instance_id = ? ORDER BY execution_id DESC FOR UPDATE",
                self.tables.executions
            );
            let exec_rows = sqlx::query(sqlx::AssertSqlSafe(execs_sql))
                .bind(instance_id)
                .fetch_all(&mut *tx)
                .await
                .map_err(TxError::BeforeCommit)?;

            let keep_n = options.keep_last.unwrap_or(0) as usize;
            let mut to_prune = Vec::new();
            for (idx, row) in exec_rows.iter().enumerate() {
                let exec_id: i64 = row
                    .try_get("execution_id")
                    .map_err(TxError::BeforeCommit)?;
                let status: String = row.try_get("status").map_err(TxError::BeforeCommit)?;
                let completed_at: Option<i64> = row
                    .try_get("completed_at")
                    .map_err(TxError::BeforeCommit)?;

                // Never prune current execution or Running executions, or within top `keep_last`.
                if exec_id == current_exec_id || status == "Running" || idx < keep_n {
                    continue;
                }

                if let Some(cutoff) = options.completed_before {
                    let Some(done_at) = completed_at else {
                        continue;
                    };
                    if done_at >= cutoff as i64 {
                        continue;
                    }
                }

                to_prune.push(exec_id);
            }

            // Delete in table order and keep every chunk inside the same transaction.
            let mut result = PruneResult {
                instances_processed: 1,
                ..Default::default()
            };
            for (table, deleted) in [
                (&self.tables.history, &mut result.events_deleted),
                (&self.tables.executions, &mut result.executions_deleted),
            ] {
                for ids in to_prune.chunks(MAX_IN_CLAUSE_ITEMS) {
                    let placeholders = vec!["?"; ids.len()].join(", ");
                    let sql = format!(
                        "DELETE FROM {table} WHERE instance_id = ? AND execution_id IN ({placeholders})"
                    );
                    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(instance_id);
                    for id in ids {
                        query = query.bind(*id);
                    }
                    *deleted += query
                        .execute(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?
                        .rows_affected();
                }
            }

            tx.commit().await.map_err(TxError::Commit)?;
            Ok(result)
        })
        .await
    }
}

#[async_trait::async_trait]
impl<P: PoolResolver> ProviderAdmin for MysqlProvider<P> {
    async fn list_instances(&self) -> Result<Vec<String>, ProviderError> {
        let sql = format!(
            "SELECT instance_id FROM {} ORDER BY created_at DESC, seq_id DESC",
            self.tables.instances
        );
        self.run_read("list_instances", |pool| {
            let sql = sql.clone();
            async move {
                sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .fetch_all(&pool)
                    .await
            }
        })
        .await
    }

    async fn list_instances_by_status(&self, status: &str) -> Result<Vec<String>, ProviderError> {
        let sql = format!(
            "SELECT i.instance_id \
             FROM {} i \
             JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id \
             WHERE e.status = ? \
             ORDER BY i.created_at DESC, i.seq_id DESC",
            self.tables.instances, self.tables.executions
        );
        self.run_read("list_instances_by_status", |pool| {
            let sql = sql.clone();
            async move {
                sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .bind(status)
                    .fetch_all(&pool)
                    .await
            }
        })
        .await
    }

    async fn list_executions(&self, instance: &str) -> Result<Vec<u64>, ProviderError> {
        let sql = format!(
            "SELECT execution_id FROM {} WHERE instance_id = ? ORDER BY execution_id ASC",
            self.tables.executions
        );
        let ids: Vec<i64> = self
            .run_read("list_executions", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .fetch_all(&pool)
                        .await
                }
            })
            .await?;

        Ok(ids.into_iter().map(|id| id.max(0) as u64).collect())
    }

    async fn read_history_with_execution_id(
        &self,
        instance: &str,
        execution_id: u64,
    ) -> Result<Vec<Event>, ProviderError> {
        duroxide::providers::Provider::read_with_execution(self, instance, execution_id).await
    }

    async fn read_history(&self, instance: &str) -> Result<Vec<Event>, ProviderError> {
        let exec_id = self.latest_execution_id(instance).await?;
        self.read_history_with_execution_id(instance, exec_id).await
    }

    async fn latest_execution_id(&self, instance: &str) -> Result<u64, ProviderError> {
        let sql = format!(
            "SELECT COALESCE(MAX(execution_id), 1) AS max_exec FROM {} WHERE instance_id = ?",
            self.tables.executions
        );
        let max_exec: i64 = self
            .run_read("latest_execution_id", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .fetch_one(&pool)
                        .await
                }
            })
            .await?;

        Ok(max_exec.max(1) as u64)
    }

    async fn get_instance_info(&self, instance: &str) -> Result<InstanceInfo, ProviderError> {
        let error = |e| sqlx_to_provider_error("get_instance_info", e);
        let sql = format!(
            "SELECT \
                i.instance_id, \
                i.orchestration_name, \
                i.orchestration_version, \
                i.current_execution_id, \
                i.created_at, \
                i.updated_at, \
                i.parent_instance_id, \
                e.status, \
                e.output \
             FROM {} i \
             LEFT JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id \
             WHERE i.instance_id = ?",
            self.tables.instances, self.tables.executions
        );

        let row = self
            .run_read("get_instance_info", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .fetch_optional(&pool)
                        .await
                }
            })
            .await?;

        let Some(row) = row else {
            return Err(ProviderError::permanent(
                "get_instance_info",
                format!("Instance {instance} not found"),
            ));
        };

        let instance_id: String = row.try_get("instance_id").map_err(error)?;
        let orchestration_name: String = row.try_get("orchestration_name").map_err(error)?;
        let orchestration_version: String = row
            .try_get::<Option<String>, _>("orchestration_version")
            .map_err(error)?
            .unwrap_or_else(|| "unknown".to_string());
        let current_execution_id: i64 = row.try_get("current_execution_id").map_err(error)?;
        let created_at: i64 = row.try_get("created_at").map_err(error)?;
        let updated_at: i64 = row.try_get("updated_at").map_err(error)?;
        let parent_instance_id: Option<String> =
            row.try_get("parent_instance_id").map_err(error)?;
        let status: String = row
            .try_get::<Option<String>, _>("status")
            .map_err(error)?
            .unwrap_or_else(|| "Unknown".to_string());
        let output: Option<String> = row.try_get("output").map_err(error)?;

        Ok(InstanceInfo {
            instance_id,
            orchestration_name,
            orchestration_version,
            current_execution_id: current_execution_id.max(1) as u64,
            status,
            output,
            created_at: created_at.max(0) as u64,
            updated_at: updated_at.max(0) as u64,
            parent_instance_id,
        })
    }

    async fn get_execution_info(
        &self,
        instance: &str,
        execution_id: u64,
    ) -> Result<ExecutionInfo, ProviderError> {
        let error = |e| sqlx_to_provider_error("get_execution_info", e);
        let sql = format!(
            "SELECT \
                e.execution_id, \
                e.status, \
                e.output, \
                e.started_at, \
                e.completed_at, \
                COUNT(h.event_id) AS event_count \
             FROM {} e \
             LEFT JOIN {} h ON e.instance_id = h.instance_id AND e.execution_id = h.execution_id \
             WHERE e.instance_id = ? AND e.execution_id = ? \
             GROUP BY e.instance_id, e.execution_id, e.status, e.output, e.started_at, e.completed_at",
            self.tables.executions, self.tables.history
        );

        let row = self
            .run_read("get_execution_info", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(instance)
                        .bind(execution_id as i64)
                        .fetch_optional(&pool)
                        .await
                }
            })
            .await?;

        let Some(row) = row else {
            return Err(ProviderError::permanent(
                "get_execution_info",
                format!("Execution {execution_id} not found for instance {instance}"),
            ));
        };

        let exec_id: i64 = row.try_get("execution_id").map_err(error)?;
        let status: String = row.try_get("status").map_err(error)?;
        let output: Option<String> = row.try_get("output").map_err(error)?;
        let started_at: i64 = row.try_get("started_at").map_err(error)?;
        let completed_at: Option<i64> = row.try_get("completed_at").map_err(error)?;
        let event_count: i64 = row.try_get("event_count").map_err(error)?;

        Ok(ExecutionInfo {
            execution_id: exec_id.max(1) as u64,
            status,
            output,
            started_at: started_at.max(0) as u64,
            completed_at: completed_at.map(|t| t.max(0) as u64),
            event_count: event_count.max(0) as usize,
        })
    }

    async fn get_system_metrics(&self) -> Result<SystemMetrics, ProviderError> {
        let inst_sql = format!(
            "SELECT \
                COUNT(*) AS total_instances, \
                CAST(COALESCE(SUM(CASE WHEN e.status = 'Running' THEN 1 ELSE 0 END), 0) AS SIGNED) AS running_instances, \
                CAST(COALESCE(SUM(CASE WHEN e.status = 'Completed' THEN 1 ELSE 0 END), 0) AS SIGNED) AS completed_instances, \
                CAST(COALESCE(SUM(CASE WHEN e.status = 'Failed' THEN 1 ELSE 0 END), 0) AS SIGNED) AS failed_instances, \
                (SELECT COUNT(*) FROM {}) AS total_executions, \
                (SELECT COUNT(*) FROM {}) AS total_events \
             FROM {} i \
             LEFT JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id",
            self.tables.executions,
            self.tables.history,
            self.tables.instances,
            self.tables.executions
        );

        let row = self
            .run_read("get_system_metrics", |pool| {
                let inst_sql = inst_sql.clone();
                async move {
                    sqlx::query(sqlx::AssertSqlSafe(inst_sql))
                        .fetch_one(&pool)
                        .await
                }
            })
            .await?;

        let error = |e| sqlx_to_provider_error("get_system_metrics", e);
        let total_instances: i64 = row.try_get("total_instances").map_err(error)?;
        let running_instances: i64 = row.try_get("running_instances").map_err(error)?;
        let completed_instances: i64 = row.try_get("completed_instances").map_err(error)?;
        let failed_instances: i64 = row.try_get("failed_instances").map_err(error)?;
        let total_executions: i64 = row.try_get("total_executions").map_err(error)?;
        let total_events: i64 = row.try_get("total_events").map_err(error)?;

        Ok(SystemMetrics {
            total_instances: total_instances.max(0) as u64,
            total_executions: total_executions.max(0) as u64,
            running_instances: running_instances.max(0) as u64,
            completed_instances: completed_instances.max(0) as u64,
            failed_instances: failed_instances.max(0) as u64,
            total_events: total_events.max(0) as u64,
        })
    }

    async fn get_queue_depths(&self) -> Result<QueueDepths, ProviderError> {
        let sql = format!(
            "SELECT (SELECT COUNT(*) FROM {} WHERE lock_token IS NULL), \
                    (SELECT COUNT(*) FROM {} WHERE lock_token IS NULL)",
            self.tables.orchestrator_queue, self.tables.worker_queue
        );
        let (oq, wq): (i64, i64) = self
            .run_read("get_queue_depths", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query_as(sqlx::AssertSqlSafe(sql))
                        .fetch_one(&pool)
                        .await
                }
            })
            .await?;

        Ok(QueueDepths {
            orchestrator_queue: oq.max(0) as usize,
            worker_queue: wq.max(0) as usize,
            timer_queue: 0,
        })
    }

    async fn list_children(&self, instance_id: &str) -> Result<Vec<String>, ProviderError> {
        let sql = format!(
            "SELECT instance_id FROM {} WHERE parent_instance_id = ? ORDER BY seq_id ASC",
            self.tables.instances
        );
        self.run_read("list_children", |pool| {
            let sql = sql.clone();
            async move {
                sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .bind(instance_id)
                    .fetch_all(&pool)
                    .await
            }
        })
        .await
    }

    async fn get_instance_tree(&self, instance_id: &str) -> Result<InstanceTree, ProviderError> {
        let mut children: HashMap<String, Vec<String>> = HashMap::new();
        let mut seen = HashSet::from([instance_id.to_owned()]);
        let mut level = vec![instance_id.to_owned()];
        while !level.is_empty() {
            let mut next = Vec::new();
            for parents in level.chunks(MAX_IN_CLAUSE_ITEMS) {
                if let [parent] = parents {
                    let mut ids = self.list_children(parent).await?;
                    ids.retain(|id| seen.insert(id.clone()));
                    next.extend(ids.iter().cloned());
                    children.insert(parent.clone(), ids);
                    continue;
                }

                // Use the stored parent ID as the map key even when the DB
                // collation matches a child reference with trailing spaces.
                let placeholders = vec!["?"; parents.len()].join(", ");
                let sql = format!(
                    "SELECT p.instance_id, c.instance_id FROM {0} p \
                     JOIN {0} c ON c.parent_instance_id = p.instance_id \
                     WHERE p.instance_id IN ({placeholders}) ORDER BY c.seq_id ASC",
                    self.tables.instances
                );
                let rows: Vec<(String, String)> = self
                    .run_read("get_instance_tree", |pool| {
                        let sql = sql.clone();
                        async move {
                            let mut query = sqlx::query_as(sqlx::AssertSqlSafe(sql));
                            for parent in parents {
                                query = query.bind(parent);
                            }
                            query.fetch_all(&pool).await
                        }
                    })
                    .await?;
                for (parent, child) in rows {
                    if seen.insert(child.clone()) {
                        next.push(child.clone());
                        children.entry(parent).or_default().push(child);
                    }
                }
            }
            level = next;
        }

        // Match ProviderAdmin's depth-first stack order despite reading by level.
        let mut all_ids = Vec::with_capacity(seen.len());
        let mut stack = vec![instance_id.to_owned()];
        while let Some(id) = stack.pop() {
            if let Some(ids) = children.remove(&id) {
                stack.extend(ids);
            }
            all_ids.push(id);
        }
        Ok(InstanceTree {
            root_id: instance_id.to_owned(),
            all_ids,
        })
    }

    async fn get_parent_id(&self, instance_id: &str) -> Result<Option<String>, ProviderError> {
        let sql = format!(
            "SELECT parent_instance_id FROM {} WHERE instance_id = ?",
            self.tables.instances
        );
        let parent: Option<Option<String>> = self
            .run_read("get_parent_id", |pool| {
                let sql = sql.clone();
                async move {
                    sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                        .bind(instance_id)
                        .fetch_optional(&pool)
                        .await
                }
            })
            .await?;

        parent.ok_or_else(|| {
            ProviderError::permanent("get_parent_id", format!("Instance {instance_id} not found"))
        })
    }

    async fn delete_instances_atomic(
        &self,
        ids: &[String],
        force: bool,
    ) -> Result<DeleteInstanceResult, ProviderError> {
        self.delete_instances(ids, DeleteMode::from_force(force))
            .await
    }

    async fn delete_instance_bulk(
        &self,
        filter: InstanceFilter,
    ) -> Result<DeleteInstanceResult, ProviderError> {
        let roots = self
            .select_bulk_instance_ids("delete_instance_bulk", true, &filter)
            .await?;

        let mut total = DeleteInstanceResult::default();
        for root_id in &roots {
            let tree = self.get_instance_tree(root_id).await?;
            let mode = DeleteMode::Bulk {
                root: root_id,
                completed_before: filter.completed_before,
            };
            let sub = self.delete_instances(&tree.all_ids, mode).await?;
            total.instances_deleted += sub.instances_deleted;
            total.executions_deleted += sub.executions_deleted;
            total.events_deleted += sub.events_deleted;
            total.queue_messages_deleted += sub.queue_messages_deleted;
        }

        Ok(total)
    }

    async fn prune_executions(
        &self,
        instance_id: &str,
        options: PruneOptions,
    ) -> Result<PruneResult, ProviderError> {
        self.prune_executions_inner(instance_id, &options, false)
            .await
    }

    async fn prune_executions_bulk(
        &self,
        filter: InstanceFilter,
        options: PruneOptions,
    ) -> Result<PruneResult, ProviderError> {
        let instance_ids = self
            .select_bulk_instance_ids("prune_executions_bulk", false, &filter)
            .await?;

        let mut total = PruneResult::default();
        for inst_id in &instance_ids {
            let sub = self.prune_executions_inner(inst_id, &options, true).await?;
            total.instances_processed += sub.instances_processed;
            total.executions_deleted += sub.executions_deleted;
            total.events_deleted += sub.events_deleted;
        }

        Ok(total)
    }
}

impl<P: PoolResolver> MysqlProvider<P> {
    async fn delete_instances(
        &self,
        ids: &[String],
        mode: DeleteMode<'_>,
    ) -> Result<DeleteInstanceResult, ProviderError> {
        if ids.is_empty() {
            return Ok(DeleteInstanceResult::default());
        }

        // Deduplicate and sort IDs to maintain deterministic row-lock acquisition order.
        let mut sorted_ids: Vec<String> = ids.to_vec();
        sorted_ids.sort();
        sorted_ids.dedup();
        let id_set: HashSet<&str> = sorted_ids.iter().map(String::as_str).collect();

        self.run_tx("delete_instances_atomic", |mut tx| {
            let sorted_ids = &sorted_ids;
            let id_set = &id_set;
            async move {
                // Lock Order Step 1: Lock matching instance_locks rows FIRST in bounded chunks.
                for chunk in sorted_ids.chunks(MAX_IN_CLAUSE_ITEMS) {
                    let placeholders = vec!["?"; chunk.len()].join(", ");
                    let lock_il_sql = format!(
                        "SELECT instance_id FROM {} WHERE instance_id IN ({placeholders}) ORDER BY instance_id ASC FOR UPDATE",
                        self.tables.instance_locks
                    );
                    let mut lock_il_query = sqlx::query(sqlx::AssertSqlSafe(lock_il_sql));
                    for id in chunk {
                        lock_il_query = lock_il_query.bind(id);
                    }
                    lock_il_query
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                }

                // Lock matching instances rows and verify existence + status inside the transaction.
                let mut instances_deleted = 0u64;
                for chunk in sorted_ids.chunks(MAX_IN_CLAUSE_ITEMS) {
                    let placeholders = vec!["?"; chunk.len()].join(", ");
                    let check_sql = format!(
                        "SELECT i.instance_id, e.status, i.parent_instance_id, e.completed_at \
                         FROM {} i \
                         LEFT JOIN {} e ON i.instance_id = e.instance_id AND i.current_execution_id = e.execution_id \
                         WHERE i.instance_id IN ({placeholders}) \
                         ORDER BY i.instance_id ASC FOR UPDATE",
                        self.tables.instances, self.tables.executions
                    );
                    let mut check_query = sqlx::query(sqlx::AssertSqlSafe(check_sql));
                    for id in chunk {
                        check_query = check_query.bind(id);
                    }
                    let found_rows = check_query
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;

                    if matches!(mode, DeleteMode::Bulk { .. }) && found_rows.len() != chunk.len() {
                        tx.rollback().await.map_err(TxError::BeforeCommit)?;
                        return Ok(DeleteInstanceResult::default());
                    }
                    for row in &found_rows {
                        let allowed = mode.allows(
                            row.try_get("instance_id").map_err(TxError::BeforeCommit)?,
                            row.try_get("status").map_err(TxError::BeforeCommit)?,
                            row.try_get("parent_instance_id").map_err(TxError::BeforeCommit)?,
                            row.try_get("completed_at").map_err(TxError::BeforeCommit)?,
                            id_set,
                        );
                        match allowed {
                            Ok(true) => {}
                            Ok(false) => {
                                tx.rollback().await.map_err(TxError::BeforeCommit)?;
                                return Ok(DeleteInstanceResult::default());
                            }
                            Err(error) => {
                                let _ = tx.rollback().await;
                                return Err(TxError::Provider(error));
                            }
                        }
                    }
                    instances_deleted += found_rows.len() as u64;
                }

                // Orphan check inside transaction to prevent TOCTOU child creation races.
                // Check membership in Rust so placeholder count stays bounded even on huge trees.
                for chunk in sorted_ids.chunks(MAX_IN_CLAUSE_ITEMS) {
                    let placeholders = vec!["?"; chunk.len()].join(", ");
                    let orphan_sql = format!(
                        "SELECT instance_id, parent_instance_id FROM {} \
                         WHERE parent_instance_id IN ({placeholders}) \
                         ORDER BY instance_id ASC FOR UPDATE",
                        self.tables.instances
                    );
                    let mut orphan_query = sqlx::query(sqlx::AssertSqlSafe(orphan_sql));
                    for id in chunk {
                        orphan_query = orphan_query.bind(id);
                    }
                    let child_rows = orphan_query
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(TxError::BeforeCommit)?;
                    for row in child_rows {
                        let child_id: String =
                            row.try_get("instance_id").map_err(TxError::BeforeCommit)?;
                        if !id_set.contains(child_id.as_str()) {
                            if matches!(mode, DeleteMode::Bulk { .. }) {
                                tx.rollback().await.map_err(TxError::BeforeCommit)?;
                                return Ok(DeleteInstanceResult::default());
                            }
                            let parent_id: String = row
                                .try_get("parent_instance_id")
                                .map_err(TxError::BeforeCommit)?;
                            let _ = tx.rollback().await;
                            return Err(TxError::Provider(ProviderError::permanent(
                                "delete_instances_atomic",
                                format!(
                                    "Cannot delete: instance {parent_id} has child {child_id} created after tree traversal."
                                ),
                            )));
                        }
                    }
                }

                let mut result = DeleteInstanceResult {
                    instances_deleted,
                    ..Default::default()
                };

                let mut ignored_locks = 0u64;
                let mut oq_deleted = 0u64;
                let mut wq_deleted = 0u64;
                let mut ignored_kvs = 0u64;
                let mut ignored_kvd = 0u64;
                let mut ignored_inst = 0u64;

                // Delete instance_locks first so any concurrent in-flight ack fails its lock check.
                for (table, counter) in [
                    (&self.tables.instance_locks, &mut ignored_locks),
                    (&self.tables.orchestrator_queue, &mut oq_deleted),
                    (&self.tables.worker_queue, &mut wq_deleted),
                    (&self.tables.history, &mut result.events_deleted),
                    (&self.tables.executions, &mut result.executions_deleted),
                    (&self.tables.kv_store, &mut ignored_kvs),
                    (&self.tables.kv_delta, &mut ignored_kvd),
                    (&self.tables.instances, &mut ignored_inst),
                ] {
                    for chunk in sorted_ids.chunks(MAX_IN_CLAUSE_ITEMS) {
                        let placeholders = vec!["?"; chunk.len()].join(", ");
                        let del_sql = format!(
                            "DELETE FROM {table} WHERE instance_id IN ({placeholders})"
                        );
                        let mut q = sqlx::query(sqlx::AssertSqlSafe(del_sql));
                        for id in chunk {
                            q = q.bind(id);
                        }
                        *counter += q
                            .execute(&mut *tx)
                            .await
                            .map_err(TxError::BeforeCommit)?
                            .rows_affected();
                    }
                }
                result.queue_messages_deleted = oq_deleted + wq_deleted;

                tx.commit().await.map_err(TxError::Commit)?;
                Ok(result)
            }
        })
        .await
    }
}
