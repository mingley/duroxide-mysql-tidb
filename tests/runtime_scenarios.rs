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

async fn retention_preserves_active_work(provider: Arc<dyn Provider>) {
    use duroxide::{ClientError, InstanceFilter};

    let client = Client::new(provider.clone());
    let continuation = WorkItem::ContinueAsNew {
        instance: "roll".into(),
        orchestration: "Test".into(),
        input: "next".into(),
        version: None,
        parent_instance: None,
        parent_id: None,
        parent_execution_id: None,
        carry_forward_events: vec![],
        initial_custom_status: None,
    };
    // Pause at committed turn boundaries. Put the continuation on the queue last
    // so the fixture cannot claim it while setting up the other instances.
    for (id, parent, status) in [
        ("parent", None, "Completed"),
        ("child", Some("parent"), "Running"),
        ("done", None, "Failed"),
        ("done-child", Some("done"), "Completed"),
        ("roll", None, "ContinuedAsNew"),
    ] {
        let token = claim_start(&*provider, id).await;
        let messages = if id == "roll" {
            vec![continuation.clone()]
        } else {
            vec![]
        };
        provider
            .ack_orchestration_item(
                &token,
                1,
                vec![],
                vec![],
                messages,
                ExecutionMetadata {
                    orchestration_name: Some("Test".into()),
                    parent_instance_id: parent.map(str::to_owned),
                    status: Some(status.into()),
                    ..Default::default()
                },
                vec![],
            )
            .await
            .unwrap();
    }
    client.raise_event("roll", "signal", "after").await.unwrap();

    for id in ["roll", "parent"] {
        assert!(matches!(
            client.delete_instance(id, false).await,
            Err(ClientError::InstanceStillRunning { .. })
        ));
    }
    let removed = client
        .delete_instance_bulk(InstanceFilter::default())
        .await
        .unwrap();
    assert_eq!(removed.instances_deleted, 2);
    assert_eq!(removed.executions_deleted, 2);
    assert_eq!(removed.queue_messages_deleted, 0);
    let mut remaining = client.list_all_instances().await.unwrap();
    remaining.sort();
    assert_eq!(remaining, ["child", "parent", "roll"]);
    assert_eq!(
        client.get_instance_info("child").await.unwrap().status,
        "Running"
    );

    let (turn, _, _) = provider
        .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        turn.messages,
        vec![
            continuation,
            WorkItem::ExternalRaised {
                instance: "roll".into(),
                name: "signal".into(),
                data: "after".into(),
            }
        ]
    );
    let forced = client.delete_instance("roll", true).await.unwrap();
    assert_eq!(
        (forced.instances_deleted, forced.queue_messages_deleted),
        (1, 2)
    );
    assert_eq!(
        client
            .delete_instance("parent", true)
            .await
            .unwrap()
            .instances_deleted,
        2
    );
}

#[tokio::test]
async fn retention_preserves_continuations_and_active_descendants() {
    let Some(factory) = IsolatedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    retention_preserves_active_work(factory.create_provider().await).await;
    factory.finish().await;
}

#[cfg(feature = "memory")]
#[tokio::test]
async fn memory_retention_preserves_continuations_and_active_descendants() {
    retention_preserves_active_work(Arc::new(duroxide_mysql_tidb::MemoryProvider::new())).await;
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
async fn buffered_events_do_not_starve_later_starts() {
    let filter = DispatcherCapabilityFilter::default_for_current_build();
    for capability in [None, Some(&filter)] {
        let Some(factory) = common::SharedMysqlTestFactory::new_or_skip().await else {
            return;
        };
        let store = factory.mysql_provider().clone();
        let provider = store.with_candidate_batch_size(1);
        let client = Client::new(Arc::new(provider.clone()));
        let timeout = Duration::from_secs(30);
        for id in ["early", "later"] {
            client.raise_event(id, "signal", id).await.unwrap();
        }
        client
            .start_orchestration("ready", "Independent", "")
            .await
            .unwrap();

        // Each poll tries at most one instance. Clones share scan progress.
        for _ in 0..2 {
            let poll = provider
                .clone()
                .fetch_orchestration_item(timeout, Duration::ZERO, capability)
                .await
                .unwrap();
            assert!(poll.is_none());
        }
        for id in ["ready", "early", "later"] {
            if id != "ready" {
                client.start_orchestration(id, "Test", "").await.unwrap();
            }
            let (item, token, attempts) = provider
                .fetch_orchestration_item(timeout, Duration::ZERO, capability)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(item.instance, id);
            assert_eq!(attempts, 1);
            let events: Vec<_> = item
                .messages
                .iter()
                .filter_map(|msg| match msg {
                    WorkItem::ExternalRaised { data, .. } => Some(data.as_str()),
                    _ => None,
                })
                .collect();
            if id == "ready" {
                assert!(events.is_empty());
            } else {
                assert_eq!(events, [id]);
            }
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
        factory.finish().await;
    }
}

#[tokio::test]
async fn instance_tree_batches_wide_levels_in_depth_first_order() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let Some(factory) = common::SharedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    let store = factory.mysql_provider();
    let mut rows = vec![("root".to_owned(), None)];
    for i in 0..501 {
        rows.push((format!("child-{i}"), Some("root")));
    }
    rows.push(("first".into(), Some("child-0")));
    rows.push(("last".into(), Some("child-500")));
    let mut insert = sqlx::QueryBuilder::new(format!(
        "INSERT INTO `{}instances` (instance_id, parent_instance_id, orchestration_name, created_at, updated_at, seq_id) ",
        store.table_prefix()
    ));
    insert.push_values(rows.iter().enumerate(), |mut row, (i, (id, parent))| {
        row.push_bind(id)
            .push_bind(*parent)
            .push_bind("Tree")
            .push_bind(0_i64)
            .push_bind(0_i64)
            .push_bind(i as i64);
    });
    insert.build().execute(store.pool()).await.unwrap();

    // Each run_read resolves the pool once in the absence of retries.
    let reads = Arc::new(AtomicUsize::new(0));
    let counter = reads.clone();
    let pool = store.pool().clone();
    let provider = MysqlProvider::from_pool_fn(
        move || {
            counter.fetch_add(1, Ordering::Relaxed);
            Ok::<_, String>(pool.clone())
        },
        store.table_prefix(),
        false,
    )
    .await
    .unwrap();
    let client = Client::new(Arc::new(provider));
    let tree = client.get_instance_tree("root").await.unwrap();
    assert_eq!(reads.load(Ordering::Relaxed), 4); // root + two chunks + leaves
    assert_eq!(tree.root_id, "root");
    assert_eq!(tree.size(), rows.len());
    let mut expected = vec![String::from("root"), "child-500".into(), "last".into()];
    expected.extend((0..500).rev().map(|i| format!("child-{i}")));
    expected.push("first".into());
    assert_eq!(tree.all_ids, expected);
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

#[tokio::test]
async fn round_robin_pool_resolver_transparently_fails_over_dead_host() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use duroxide::providers::{ProviderAdmin, SessionFetchConfig};

    let Some(url) = test_database_url() else {
        return;
    };
    let live_pool = new_test_pool(&url).await;
    let dead_pool = duroxide_mysql_tidb::MySqlPool::connect_lazy(&url).unwrap();
    dead_pool.close().await;

    let rand_id = uuid::Uuid::new_v4().simple().to_string();
    let prefix = format!("rr_{}_", &rand_id[..12]);
    for stmt in schema_statements(&prefix).unwrap() {
        sqlx::query(sqlx::AssertSqlSafe(stmt.as_str()))
            .execute(&live_pool)
            .await
            .unwrap();
    }

    // Alternate dead -> live so every operation starting on an even index hits the dead pool first.
    let counter = Arc::new(AtomicUsize::new(0));
    let dead_for_fn = dead_pool.clone();
    let live_for_fn = live_pool.clone();
    let counter_for_fn = Arc::clone(&counter);
    let provider = MysqlProvider::from_pool_fn(
        move || -> Result<duroxide_mysql_tidb::MySqlPool, &'static str> {
            let idx = counter_for_fn.fetch_add(1, Ordering::SeqCst);
            if idx.is_multiple_of(2) {
                Ok(dead_for_fn.clone())
            } else {
                Ok(live_for_fn.clone())
            }
        },
        &prefix,
        false,
    )
    .await
    .unwrap();

    // Every call must transparently fail over from dead_pool to live_pool without returning Err.
    provider.ping().await.unwrap();
    provider.get_queue_depths().await.unwrap();

    let instance = "rr-failover-1";
    provider
        .enqueue_for_orchestrator(
            WorkItem::StartOrchestration {
                instance: instance.into(),
                orchestration: "Flow".into(),
                input: "{}".into(),
                version: Some("1.0.0".into()),
                parent_instance: None,
                parent_id: None,
                parent_execution_id: None,
                execution_id: 1,
            },
            None,
        )
        .await
        .unwrap();

    let (item, orch_token, _) = provider
        .fetch_orchestration_item(Duration::from_secs(30), Duration::ZERO, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(item.instance, instance);
    provider
        .renew_orchestration_item_lock(&orch_token, Duration::from_secs(30))
        .await
        .unwrap();
    provider
        .ack_orchestration_item(
            &orch_token,
            1,
            vec![],
            vec![WorkItem::ActivityExecute {
                instance: instance.into(),
                execution_id: 1,
                id: 1,
                name: "Act".into(),
                input: "hi".into(),
                session_id: Some("sess-rr".into()),
                tag: None,
            }],
            vec![],
            ExecutionMetadata {
                orchestration_name: Some("Flow".into()),
                ..Default::default()
            },
            vec![],
        )
        .await
        .unwrap();

    let sess_cfg = SessionFetchConfig {
        owner_id: "worker-rr".into(),
        lock_timeout: Duration::from_secs(30),
    };
    let (_work, work_token, _) = provider
        .fetch_work_item(
            Duration::from_secs(30),
            Duration::ZERO,
            Some(&sess_cfg),
            &TagFilter::DefaultOnly,
        )
        .await
        .unwrap()
        .unwrap();
    provider
        .renew_work_item_lock(&work_token, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(
        provider
            .renew_session_lock(
                &["worker-rr"],
                Duration::from_secs(30),
                Duration::from_secs(300)
            )
            .await
            .unwrap(),
        1
    );
    provider.ack_work_item(&work_token, None).await.unwrap();
    let info = provider.get_instance_info(instance).await.unwrap();
    assert_eq!(info.instance_id, instance);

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
            .execute(&live_pool)
            .await;
    }
    live_pool.close().await;
}

#[tokio::test]
async fn bulk_admin_chunks_large_filters_and_empty_tag_filters_are_valid() {
    use std::collections::HashSet;

    use common::SharedMysqlTestFactory;
    use duroxide::providers::{InstanceFilter, ProviderAdmin, PruneOptions};

    let Some(factory) = SharedMysqlTestFactory::new_or_skip().await else {
        return;
    };
    let provider = factory.mysql_provider();

    // Empty TagFilter::Tags and TagFilter::DefaultAnd must never generate invalid `IN ()` SQL.
    provider
        .enqueue_for_worker(WorkItem::ActivityExecute {
            instance: "tag-inst".into(),
            execution_id: 1,
            id: 1,
            name: "Untagged".into(),
            input: "{}".into(),
            session_id: None,
            tag: None,
        })
        .await
        .unwrap();
    assert!(
        provider
            .fetch_work_item(
                Duration::from_secs(10),
                Duration::ZERO,
                None,
                &TagFilter::Tags(HashSet::new()),
            )
            .await
            .unwrap()
            .is_none()
    );
    let (_, wtok, _) = provider
        .fetch_work_item(
            Duration::from_secs(10),
            Duration::ZERO,
            None,
            &TagFilter::DefaultAnd(HashSet::new()),
        )
        .await
        .unwrap()
        .unwrap();
    provider.ack_work_item(&wtok, None).await.unwrap();

    // Seed 505 completed instances (> MAX_IN_CLAUSE_ITEMS = 500) to exercise chunked bulk queries
    // and chunked atomic deletion.
    let ids: Vec<String> = (0..505).map(|i| format!("bulk-{i:04}")).collect();
    for chunk in (0_i64..505).collect::<Vec<_>>().chunks(200) {
        let mut inst_qb = sqlx::QueryBuilder::new(format!(
            "INSERT INTO `{}instances` (instance_id, orchestration_name, current_execution_id, created_at, updated_at, seq_id) ",
            provider.table_prefix()
        ));
        inst_qb.push_values(chunk, |mut row, &i| {
            row.push_bind(format!("bulk-{i:04}"))
                .push_bind("BulkFlow")
                .push_bind(2_i64)
                .push_bind(1_000 + i)
                .push_bind(1_000 + i)
                .push_bind(i + 1);
        });
        inst_qb.build().execute(provider.pool()).await.unwrap();

        let mut exec_qb = sqlx::QueryBuilder::new(format!(
            "INSERT INTO `{}executions` (instance_id, execution_id, status, started_at, completed_at) ",
            provider.table_prefix()
        ));
        exec_qb.push_values(
            chunk.iter().flat_map(|&i| [(i, 1_i64), (i, 2_i64)]),
            |mut row, (i, exec_id)| {
                row.push_bind(format!("bulk-{i:04}"))
                    .push_bind(exec_id)
                    .push_bind("Completed")
                    .push_bind(1_000 + i)
                    .push_bind(2_000 + i);
            },
        );
        exec_qb.build().execute(provider.pool()).await.unwrap();
    }

    // Prune across >500 IDs (including one nonexistent ID) without failing.
    let mut filter_ids = ids.clone();
    filter_ids.push("bulk-missing".into());
    let pruned = provider
        .prune_executions_bulk(
            InstanceFilter {
                instance_ids: Some(filter_ids.clone()),
                completed_before: None,
                limit: Some(600),
            },
            PruneOptions {
                keep_last: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(pruned.instances_processed, 505);
    assert_eq!(pruned.executions_deleted, 505);

    // Delete oldest 10 across chunk boundary and confirm exact oldest ordering.
    let first_ten = provider
        .delete_instance_bulk(InstanceFilter {
            instance_ids: Some(filter_ids),
            completed_before: None,
            limit: Some(10),
        })
        .await
        .unwrap();
    assert_eq!(first_ten.instances_deleted, 10);
    assert!(provider.get_instance_info("bulk-0000").await.is_err());
    assert!(provider.get_instance_info("bulk-0009").await.is_err());
    assert!(provider.get_instance_info("bulk-0010").await.is_ok());

    // Delete all remaining 495 plus duplicates in one atomic multi-chunk call.
    let mut remaining = ids[10..].to_vec();
    remaining.extend(ids[10..20].iter().cloned());
    let deleted = provider
        .delete_instances_atomic(&remaining, true)
        .await
        .unwrap();
    assert_eq!(deleted.instances_deleted, 495);
    assert!(provider.list_instances().await.unwrap().is_empty());

    factory.finish().await;
}
