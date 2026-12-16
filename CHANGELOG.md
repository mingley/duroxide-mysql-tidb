# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.3] - 2026-12-15

### Fixed
- Let orchestration polls advance past buffered events for instances that have not started. This keeps unrelated workflows runnable even when those events fill the candidate window.
- Point the `MemoryProvider` example at the 0.2 provider series.

### Changed
- Batch instance-tree lookups by level in groups of up to 500 parents, preserving the existing depth-first order and deletion checks.

### Security
- Omit connection details and in-memory workflow state from `Debug` output for `MysqlProviderConfig` and `MemoryProvider`.
- Require `serde_json` 1.0.157 or later. Update the project lockfile to `url` 2.5.9 and replace the yanked Serde 1.0.229 packages with 1.0.230.

## [0.2.2] - 2026-12-09

### Fixed
- Non-forced deletion preserves the queued next execution of a workflow that called `ContinueAsNew`. Bulk retention deletes a tree only when its root and every descendant have completed or failed.

## [0.2.1] - 2026-12-03

### Added
- `MysqlProvider::ping` for health checks (using `PoolResolver` failover when configured), `PoolResolver::supports_failover` (default `true`, `false` for static `MySqlPool`), and `MysqlProviderConfig::test_before_acquire`.

### Changed
- Transparently fail over across distinct pools from `PoolResolver` on pool/connection errors (`PoolTimedOut`, `PoolClosed`, `Io`, server shutdown/failover codes) across reads, queue polls, lease renewals, transactions, and management operations, without adding latency to static single-pool configurations.
- Retry server-aborted concurrency conflicts and queue-ID collisions across transactional and idempotent operations, while never replaying ambiguous post-commit transport errors on non-idempotent writes.
- Embed a 13-bit per-process random node ID in monotonic 64-bit `next_seq_id()` values (`[41-bit ms][9-bit seq][13-bit node_id]`) and retry queue primary-key collisions so multi-pod deployments cannot hit permanent `ER_DUP_ENTRY` failures on `orchestrator_queue` or `worker_queue`.
- Expand MySQL 8.0+ and TiDB error classification (`1053`, `1077`, `1203`, `1226`, `1290` read-only, `1317`, `1836`, `1927`, `3024`, `4031`, TiDB `9008`/`9010`/`9011`/`9015`, transient `Protocol` EOFs), and classify TiDB `8003`/`8004` (`ErrTxnTooLarge`) as permanent.
- Chunk `IN (...)` clauses to 500 items in `delete_instances_atomic`, `delete_instance_bulk`, `prune_executions_bulk`, and `renew_session_lock`, and skip concurrently deleted instances during `prune_executions_bulk`.
- Batch history, worker and orchestration inserts within the acknowledgement transaction. Batches respect a row cap and the session packet limit. Cancelled activity IDs and execution-prune deletes use bounded parameter lists.
- Apply KV clears and terminal merges in SQL. KV lookups, instance statistics, queue depths and system metrics each use one statement. Instance statistics return counts and byte totals without transferring KV values.
- Resolve and lock orchestration leases in one query for acknowledgement, abandonment and renewal. Acknowledgement retries emit a debug event with the attempt and backoff.
- Add `MysqlProvider::with_candidate_batch_size` for external pools and resolvers, `MysqlProvider::table_prefix`, and a runnable database-backed greeting example.

### Fixed
- Handle empty `TagFilter::Tags` and `TagFilter::DefaultAnd` sets without generating invalid `IN ()` SQL.
- Skip contended queue candidates on `FOR UPDATE` / lock-update conflicts during `fetch_orchestration_item` and `fetch_work_item`, warn when skipping malformed orchestrator queue entries, and explicitly roll back the transaction before returning corrupt-history errors.
- Compare pinned version components lexicographically so large minor or patch numbers do not collide. Preserve Duroxide 0.2.1's first-range rule.
- Roll back orchestration claims when the history query fails. Malformed stored events retain their separate corruption handling.
- Propagate SQL row decoding errors from management and queue operations. Use the driver's vendor error numbers and unique-violation classification.

## [0.2.0] - 2026-12-03

### Changed
- Upgraded `duroxide` dependency from `0.1.32` to `0.2.1` and wired all 234 official Duroxide provider validation tests (`ack_work_item_duplicate_rejected`, `worker_deferred_item_does_not_starve_ready_work`).
- Ordered eligible worker fetches by `(visible_at ASC, id ASC)` (including session-aware and tagged fetches) so deferred work items do not starve already-ready work once visible; existing worker queue indexes support this ordering.

### Fixed
- Sampled fresh timestamps after `worker_queue` commits in `ack_work_item` and `renew_work_item_lock` when piggyback-updating `sessions.last_activity_at`, enforced monotonicity with `GREATEST`, and retried transient conflicts instead of silently ignoring errors.
- Batched integration-test table cleanup into a single transaction and reduced fsync contention in CI MySQL 8.0 conformance runs.

## [0.1.2] - 2026-11-24

### Added
- `PoolResolver` trait, `FnPoolResolver`, `MysqlProvider::from_pool_fn`, `MysqlProvider::from_pool_resolver`, and `MysqlProvider::resolve_pool` so callers backed by external multi-host connection managers (DNS SRV discovery, proxy rotation, or TLS/credential reloads) can resolve a live `MySqlPool` per storage operation without pinning a single startup pool.
- Live pool-rotation failover scenario test (`pool_resolver_fails_over_after_old_pool_closes`) in `tests/runtime_scenarios.rs`.

## [0.1.1] - 2026-11-16

### Added
- Optional `memory` Cargo feature providing `MemoryProvider`, a pure-Rust, zero-C in-memory `Provider` and `ProviderAdmin` implementation passing all 232 Duroxide `provider_validations` tests and runtime scenarios.

### Fixed
- Bounded `MySqlPool::close()` timeout in integration test teardown to prevent hangs when `Runtime::shutdown` aborts in-flight transactions.

## [0.1.0] - 2026-11-12

### Added
- Full `duroxide::providers::Provider` and `ProviderAdmin` implementation for MySQL 8.0+ and TiDB over `sqlx` (`0.9`).
- Strict-DDL canonical schema (`sql/0001_init.sql` and `schema_ddl`) with `utf8mb4_bin` collation, monotonic 64-bit `BIGINT` sequence IDs, and no stored procedures, `SKIP LOCKED`, `AUTO_INCREMENT`, `FOREIGN KEY`s, `CHECK` constraints, or secondary `UNIQUE` indexes.
- Multi-tenant `table_prefix` isolation, configurable connection pooling, custom `MySqlConnectOptions` TLS/mTLS support, and optional `auto_migrate(false)` mode for external DDL pipelines.
- Conformance test harness covering all 232 official Duroxide provider validation tests plus runtime scenario tests on MySQL 8.0 and TiDB 8.5.
