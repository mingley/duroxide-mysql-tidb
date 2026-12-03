#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{IsolatedMysqlTestFactory, new_test_pool, test_database_url};
use duroxide::provider_validations::ProviderFactory;
use duroxide::providers::{
    DispatcherCapabilityFilter, ExecutionMetadata, Provider, ScheduledActivityIdentifier,
    SemverRange, TagFilter, WorkItem,
};
use duroxide::runtime::registry::ActivityRegistry;
use duroxide::runtime::{self, RuntimeOptions};
use duroxide::{
    ActivityContext, Client, Either2, Event, EventKind, OrchestrationContext,
    OrchestrationRegistry, OrchestrationStatus,
};
use duroxide_mysql_tidb::{MysqlProvider, MysqlProviderConfig, schema_statements};

#[tokio::test]
async fn end_to_end_fanout_timers_events_and_kv() {
    let Some(factory) = IsolatedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    let store = factory.create_provider().await;

    let activities = ActivityRegistry::builder()
        .register("Upper", |_ctx: ActivityContext, input: String| async move {
            Ok(input.to_uppercase())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Pipeline",
            |ctx: OrchestrationContext, input: String| async move {
                ctx.set_kv_value("phase", "fanout");

                let f1 = ctx.schedule_activity("Upper", format!("{input}-a"));
                let f2 = ctx.schedule_activity("Upper", format!("{input}-b"));
                let parts: Vec<String> = ctx
                    .join(vec![f1, f2])
                    .await
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?;

                ctx.set_kv_value("phase", "awaiting-signal");
                ctx.set_custom_status("awaiting-approval");
                let timer = ctx.schedule_timer(Duration::from_secs(30));
                let gate = ctx.schedule_wait("Approve");
                let gate_val = match ctx.select2(timer, gate).await {
                    Either2::First(()) => return Err("timed out".to_string()),
                    Either2::Second(val) => val,
                };

                ctx.set_kv_value("phase", "done");
                Ok(format!("{}:{}:{gate_val}", parts[0], parts[1]))
            },
        )
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store);

    client
        .start_orchestration("e2e-1", "Pipeline", "item")
        .await
        .unwrap();

    // Wait until custom_status reflects that fanout ran, then send external approval signal.
    let _ = client
        .wait_for_status_change(
            "e2e-1",
            0,
            Duration::from_millis(25),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    client
        .raise_event("e2e-1", "Approve", "approved")
        .await
        .unwrap();

    match client
        .wait_for_orchestration("e2e-1", Duration::from_secs(10))
        .await
        .unwrap()
    {
        OrchestrationStatus::Completed {
            output,
            custom_status,
            ..
        } => {
            assert_eq!(output, "ITEM-A:ITEM-B:approved");
            assert_eq!(custom_status.as_deref(), Some("awaiting-approval"));
        }
        other => panic!("unexpected orchestration status: {other:?}"),
    }

    assert_eq!(
        client
            .get_kv_value("e2e-1", "phase")
            .await
            .unwrap()
            .as_deref(),
        Some("done")
    );

    rt.shutdown(None).await;
    factory.finish().await;
}

#[tokio::test(flavor = "current_thread")]
async fn works_on_single_threaded_current_thread_runtime() {
    let Some(url) = test_database_url() else {
        return;
    };
    let config = MysqlProviderConfig::from_url(&url)
        .unwrap()
        .max_connections(4)
        .table_prefix("st1_");
    let provider = Arc::new(MysqlProvider::new_with_config(config).await.unwrap());

    // Ensure clean state if re-run locally.
    let pool = new_test_pool(&url).await;
    for suffix in [
        "instance_locks",
        "orchestrator_queue",
        "worker_queue",
        "sessions",
        "kv_delta",
        "kv_store",
        "history",
        "executions",
        "instances",
    ] {
        let sql = format!("DELETE FROM `st1_{suffix}`");
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&pool)
            .await
            .unwrap();
    }

    let activities = ActivityRegistry::builder()
        .register("AddOne", |_ctx: ActivityContext, val: String| async move {
            let n: i64 = val.parse().unwrap_or(0);
            Ok((n + 1).to_string())
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Step",
            |ctx: OrchestrationContext, val: String| async move {
                ctx.schedule_activity("AddOne", val).await
            },
        )
        .build();

    let opts = RuntimeOptions {
        orchestration_concurrency: 1,
        worker_concurrency: 1,
        ..Default::default()
    };
    let rt =
        runtime::Runtime::start_with_options(provider.clone(), activities, orchestrations, opts)
            .await;
    let client = Client::new(provider);

    client
        .start_orchestration("st-inst-1", "Step", "41")
        .await
        .unwrap();

    match client
        .wait_for_orchestration("st-inst-1", Duration::from_secs(10))
        .await
        .unwrap()
    {
        OrchestrationStatus::Completed { output, .. } => assert_eq!(output, "42"),
        other => panic!("unexpected status: {other:?}"),
    }

    rt.shutdown(None).await;
}

#[tokio::test]
async fn external_ddl_mode_with_auto_migrate_disabled() {
    let Some(url) = test_database_url() else {
        return;
    };
    let pool = new_test_pool(&url).await;
    let prefix = "extddl_";

    for stmt in schema_statements(prefix).unwrap() {
        sqlx::query(sqlx::AssertSqlSafe(stmt.as_str()))
            .execute(&pool)
            .await
            .unwrap();
    }

    let cfg = MysqlProviderConfig::from_url(&url)
        .unwrap()
        .table_prefix(prefix)
        .auto_migrate(false);
    let provider = MysqlProvider::new_with_config(cfg).await.unwrap();

    provider
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: "ext-1".to_string(),
                orchestration: "NoOp".to_string(),
                input: "{}".to_string(),
                version: Some("1.0.0".to_string()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: 1,
            },
            None,
        )
        .await
        .unwrap();

    let (item, token, _) = provider
        .fetch_orchestration_item(Duration::from_secs(10), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.instance, "ext-1");
    provider
        .ack_orchestration_item(
            &token,
            1,
            vec![],
            vec![],
            vec![],
            ExecutionMetadata::default(),
            vec![],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn lock_renewal_fetch_ack_abandon_contention_no_deadlocks() {
    let Some(factory) = IsolatedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    let provider = factory.create_provider().await;

    for idx in 0..8 {
        provider
            .enqueue_for_orchestrator(
                WorkItem::StartOrchestration {
                    instance: format!("contend-{idx}"),
                    orchestration: "Contend".to_string(),
                    input: "{}".to_string(),
                    version: Some("1.0.0".to_string()),
                    parent_instance: None,
                    parent_id: None,
                    parent_execution_id: None,
                    execution_id: 1,
                },
                None,
            )
            .await
            .unwrap();
    }

    let mut handles = Vec::new();
    for worker in 0..8usize {
        let p = provider.clone();
        handles.push(tokio::spawn(async move {
            for round in 0..12usize {
                if let Some((_item, token, _attempt)) = p
                    .fetch_orchestration_item(Duration::from_secs(5), Duration::ZERO, None)
                    .await
                    .unwrap()
                {
                    let p_renew = p.clone();
                    let t_renew = token.clone();
                    let renew_task = tokio::spawn(async move {
                        let _ = p_renew
                            .renew_orchestration_item_lock(&t_renew, Duration::from_secs(5))
                            .await;
                    });

                    if (worker + round).is_multiple_of(2) {
                        let _ = p.abandon_orchestration_item(&token, None, true).await;
                    } else {
                        let _ = p
                            .ack_orchestration_item(
                                &token,
                                1,
                                vec![],
                                vec![],
                                vec![],
                                ExecutionMetadata::default(),
                                vec![],
                            )
                            .await;
                    }
                    let _ = renew_task.await;
                }
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    factory.finish().await;
}

#[tokio::test]
async fn pool_resolver_fails_over_after_old_pool_closes() {
    let Some(url) = test_database_url() else {
        return;
    };

    let pool_a = new_test_pool(&url).await;
    let pool_b = new_test_pool(&url).await;
    let rand_id = uuid::Uuid::new_v4().simple().to_string();
    let prefix = format!("pr_{}_", &rand_id[..12]);

    let active_pool = Arc::new(std::sync::Mutex::new(pool_a.clone()));
    let active_for_resolver = Arc::clone(&active_pool);
    let store: Arc<dyn Provider> = Arc::new(
        MysqlProvider::from_pool_fn(
            move || -> Result<duroxide_mysql_tidb::MySqlPool, &'static str> {
                Ok(active_for_resolver.lock().unwrap().clone())
            },
            &prefix,
            true,
        )
        .await
        .unwrap(),
    );

    let activities = ActivityRegistry::builder()
        .register("Echo", |_ctx: ActivityContext, input: String| async move {
            Ok(format!("echo:{input}"))
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "EchoFlow",
            |ctx: OrchestrationContext, input: String| async move {
                ctx.schedule_activity("Echo", input).await
            },
        )
        .build();

    let rt = runtime::Runtime::start_with_options(
        store.clone(),
        activities,
        orchestrations,
        RuntimeOptions {
            dispatcher_min_poll_interval: Duration::from_millis(10),
            ..RuntimeOptions::default()
        },
    )
    .await;
    let client = Client::new(store);

    client
        .start_orchestration("failover-1", "EchoFlow", "before")
        .await
        .unwrap();
    match client
        .wait_for_orchestration("failover-1", Duration::from_secs(10))
        .await
        .unwrap()
    {
        OrchestrationStatus::Completed { output, .. } => assert_eq!(output, "echo:before"),
        other => panic!("unexpected status before failover: {other:?}"),
    }

    // Rotate to pool_b and close pool_a to simulate an SRV target leaving rotation.
    *active_pool.lock().unwrap() = pool_b.clone();
    pool_a.close().await;

    client
        .start_orchestration("failover-2", "EchoFlow", "after")
        .await
        .unwrap();
    match client
        .wait_for_orchestration("failover-2", Duration::from_secs(10))
        .await
        .unwrap()
    {
        OrchestrationStatus::Completed { output, .. } => assert_eq!(output, "echo:after"),
        other => panic!("unexpected status after failover: {other:?}"),
    }

    rt.shutdown(None).await;

    for suffix in [
        "instance_locks",
        "orchestrator_queue",
        "worker_queue",
        "sessions",
        "kv_delta",
        "kv_store",
        "history",
        "executions",
        "instances",
    ] {
        let sql = format!("DROP TABLE IF EXISTS `{prefix}{suffix}`");
        let _ = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&pool_b)
            .await;
    }
    pool_b.close().await;
}

async fn claim_start(provider: &dyn Provider, instance: &str) -> String {
    provider
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: instance.into(),
                orchestration: "Test".into(),
                input: String::new(),
                version: None,
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: 1,
            },
            None,
        )
        .await
        .unwrap();
    provider
        .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap()
        .1
}

#[tokio::test]
async fn fanout_rolls_back_late_duplicate_then_commits_in_order_across_batches() {
    let Some(factory) = IsolatedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    let provider = factory.create_provider().await;
    let instance = "multi-batch";
    let token = claim_start(provider.as_ref(), instance).await;
    let history: Vec<_> = (1..=205)
        .map(|id| {
            Event::with_event_id(
                id,
                instance,
                1,
                None,
                EventKind::ExternalEvent {
                    name: id.to_string(),
                    data: "x".repeat(1024),
                },
            )
        })
        .collect();
    let mut duplicate = history.clone();
    duplicate.push(history[0].clone());
    let err = provider
        .ack_orchestration_item(
            &token,
            1,
            duplicate,
            vec![],
            vec![],
            ExecutionMetadata::default(),
            vec![],
        )
        .await
        .expect_err("duplicate in final batch must roll back the entire turn");
    assert!(!err.is_retryable());
    assert!(
        provider
            .read_with_execution(instance, 1)
            .await
            .unwrap()
            .is_empty()
    );

    let workers = (1..=205)
        .map(|id| WorkItem::ActivityExecute {
            instance: instance.into(),
            execution_id: 1,
            id,
            name: "Echo".into(),
            input: "y".repeat(1024),
            session_id: None,
            tag: None,
        })
        .collect();
    let cancellations = (1..=203)
        .map(|activity_id| ScheduledActivityIdentifier {
            instance: instance.into(),
            execution_id: 1,
            activity_id,
        })
        .collect();
    let messages: Vec<_> = (1..=205)
        .map(|id| WorkItem::ExternalRaised {
            instance: instance.into(),
            name: id.to_string(),
            data: "z".repeat(1024),
        })
        .collect();
    provider
        .ack_orchestration_item(
            &token,
            1,
            history.clone(),
            workers,
            messages.clone(),
            ExecutionMetadata {
                orchestration_name: Some("Test".into()),
                ..Default::default()
            },
            cancellations,
        )
        .await
        .unwrap();

    let (turn, _, _) = provider
        .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(turn.history, history);
    assert_eq!(turn.messages, messages);
    for expected in [204, 205] {
        let (item, token, _) = provider
            .fetch_work_item(
                Duration::from_secs(30),
                Duration::ZERO,
                None,
                &TagFilter::Any,
            )
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(item, WorkItem::ActivityExecute { id, .. } if id == expected));
        provider.ack_work_item(&token, None).await.unwrap();
    }
    assert!(
        provider
            .fetch_work_item(
                Duration::from_secs(30),
                Duration::ZERO,
                None,
                &TagFilter::Any
            )
            .await
            .unwrap()
            .is_none()
    );
    factory.finish().await;
}

#[tokio::test]
async fn capability_filter_distinguishes_large_version_components() {
    let Some(factory) = IsolatedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    let provider = factory.create_provider().await;
    let instance = "version-components";
    let token = claim_start(provider.as_ref(), instance).await;
    let pinned = semver::Version::new(1, 0, 1000);
    provider
        .ack_orchestration_item(
            &token,
            1,
            vec![],
            vec![],
            vec![WorkItem::ExternalRaised {
                instance: instance.into(),
                name: "next".into(),
                data: String::new(),
            }],
            ExecutionMetadata {
                orchestration_name: Some("Test".into()),
                pinned_duroxide_version: Some(pinned.clone()),
                ..Default::default()
            },
            vec![],
        )
        .await
        .unwrap();
    for (version, expect_item) in [(semver::Version::new(1, 1, 0), false), (pinned, true)] {
        let filter = DispatcherCapabilityFilter {
            supported_duroxide_versions: vec![SemverRange::new(version.clone(), version)],
        };
        let result = provider
            .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, Some(&filter))
            .await
            .unwrap();
        assert_eq!(result.is_some(), expect_item);
    }
    factory.finish().await;
}

#[tokio::test]
async fn prune_counts_across_batches_and_keeps_latest_execution() {
    use common::SharedMysqlTestFactory;
    use duroxide::providers::{ProviderAdmin, PruneOptions};

    let Some(factory) = SharedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    let provider = factory.mysql_provider();
    let instance = "prune-batches";
    let token = claim_start(provider, instance).await;
    provider
        .ack_orchestration_item(
            &token,
            503,
            vec![],
            vec![],
            vec![],
            ExecutionMetadata {
                orchestration_name: Some("Test".into()),
                ..Default::default()
            },
            vec![],
        )
        .await
        .unwrap();

    // Seed prior completed executions directly so the test measures pruning rather
    // than making hundreds of unrelated runtime turns.
    let mut executions = sqlx::QueryBuilder::new(format!(
        "INSERT INTO `{}executions` (instance_id, execution_id, status, started_at) ",
        provider.table_prefix()
    ));
    executions.push_values(1_i64..503, |mut row, id| {
        row.push_bind(instance)
            .push_bind(id)
            .push_bind("Completed")
            .push_bind(0_i64);
    });
    executions.build().execute(provider.pool()).await.unwrap();
    let history = format!(
        "INSERT INTO `{0}history` (instance_id, execution_id, event_id, event_type, event_data, created_at) \
         SELECT instance_id, execution_id, 1, 'ExternalEvent', '{{}}', 0 FROM `{0}executions` WHERE instance_id = ?",
        provider.table_prefix()
    );
    sqlx::query(sqlx::AssertSqlSafe(history))
        .bind(instance)
        .execute(provider.pool())
        .await
        .unwrap();

    let result = provider
        .prune_executions(
            instance,
            PruneOptions {
                keep_last: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(result.instances_processed, 1);
    assert_eq!(result.executions_deleted, 501);
    assert_eq!(result.events_deleted, 501);
    assert_eq!(
        provider.list_executions(instance).await.unwrap(),
        vec![502, 503]
    );
    factory.finish().await;
}

#[tokio::test]
async fn history_query_failure_rolls_back_claim_without_poisoning_instance() {
    use common::SharedMysqlTestFactory;

    let Some(factory) = SharedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    let provider = factory.mysql_provider();
    let instance = "history-read-recovery";
    let token = claim_start(provider, instance).await;
    let next = WorkItem::ExternalRaised {
        instance: instance.into(),
        name: "next".into(),
        data: String::new(),
    };
    provider
        .ack_orchestration_item(
            &token,
            1,
            vec![],
            vec![],
            vec![next.clone()],
            ExecutionMetadata {
                orchestration_name: Some("Test".into()),
                ..Default::default()
            },
            vec![],
        )
        .await
        .unwrap();

    let prefix = provider.table_prefix();
    let history = format!("`{prefix}history`");
    let saved = format!("`{prefix}history_saved`");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "RENAME TABLE {history} TO {saved}"
    )))
    .execute(provider.pool())
    .await
    .unwrap();
    let failed = provider
        .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, None)
        .await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "RENAME TABLE {saved} TO {history}"
    )))
    .execute(provider.pool())
    .await
    .unwrap();

    let error = failed.expect_err("unavailable history table must surface a storage error");
    assert_eq!(error.operation, "fetch_orchestration_item");
    let (turn, _, attempts) = provider
        .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempts, 1);
    assert!(turn.history_error.is_none());
    assert_eq!(turn.messages, vec![next]);
    factory.finish().await;
}
