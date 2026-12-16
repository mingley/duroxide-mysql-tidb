# duroxide-mysql-tidb

A **MySQL 8.0+** and **TiDB** storage provider for [Duroxide](https://github.com/microsoft/duroxide), the lightweight, embeddable durable execution runtime for Rust.

Implements the complete [`Provider`](https://docs.rs/duroxide/latest/duroxide/providers/trait.Provider.html) and [`ProviderAdmin`](https://docs.rs/duroxide/latest/duroxide/providers/trait.ProviderAdmin.html) contracts over `sqlx` (`0.9`) and passes all **234** official Duroxide 0.2.1 provider validation tests on both **MySQL 8.0** and **TiDB 8.5**.

## Design Highlights

Built from the ground up to work identically on standalone MySQL 8.0+ servers, MySQL connection proxies, and distributed SQL clusters like TiDB:

- **Pure client-driven SQL transactions** — no stored procedures, triggers, views, `RETURNING` clauses, or database advisory locks.
- **No `FOR UPDATE SKIP LOCKED` required** — queue polling reads a bounded candidate window and claims items with compare-and-set updates, staying compatible with SQL proxies and strict query validators.
- **Strict-DDL schema (`sql/0001_init.sql`)** — no `AUTO_INCREMENT`, `FOREIGN KEY`s, `CHECK` constraints, generated columns, or secondary `UNIQUE` indexes:
  - `BIGINT` sequence IDs increase monotonically within each process. Each ID combines a millisecond timestamp, a sequence counter, and a random 13-bit process identifier. Worker polls sort eligible candidates by `visible_at`, then by ID.
  - Text identifiers use the case-sensitive `utf8mb4_bin` collation. In MySQL 8, this collation treats trailing ASCII spaces as insignificant in comparisons. For portable KV keys, avoid distinguishing keys solely by trailing spaces.
  - All composite primary keys and secondary indexes stay under InnoDB's 3072-byte prefix ceiling.
- **Lease lock ordering** — every orchestration mutation acquires locks in a fixed order (`instance_locks` → `orchestrator_queue` → `instances`/`executions`/`history`/`kv_*` → `worker_queue`), and worker session mutations lock `sessions` before `worker_queue`.
- **Flexible schema lifecycle** — auto-migrates on startup by default (`CREATE TABLE IF NOT EXISTS`), or disables runtime DDL (`auto_migrate(false)`) when schemas are managed by external migration pipelines.
- **Table prefixing** — isolate multiple applications or tenants inside a single MySQL/TiDB logical database via `MysqlProviderConfig::table_prefix("app1_")`.

> **Distributed SQL / Replication Note:** Lease fencing and turn commits rely on single-primary ACID linearizability. When deploying on TiDB or replicated MySQL, use a standard raft-quorum / single-primary database rather than eventually consistent active-active last-writer-wins async replication.

## Installation

The provider requires Rust 1.94 or later.

```toml
[dependencies]
duroxide = "0.2.1"
duroxide-mysql-tidb = "0.2"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

For Duroxide 0.1.32, use `duroxide-mysql-tidb = "0.1"` (0.1.2).

### Cargo Features

| Feature | Default | Description |
|---|---|---|
| `tls-rustls-ring` | Yes | Rustls TLS backend using `ring` |
| `mysql-rsa` | Yes | RSA password exchange for full `caching_sha2_password` authentication over non-TLS connections |
| `tls-rustls-aws-lc-rs` | No | Rustls TLS backend using `aws-lc-rs` |
| `tls-native` | No | Platform/OpenSSL `native-tls` backend |
| `memory` | No | Pure-Rust, zero-C `MemoryProvider` for fast in-memory testing without a database |

## Quick Start

From a checkout, set `DATABASE_URL` to a MySQL or TiDB **test database** and run `cargo run --example basic`. The [example](examples/basic.rs) creates tables with the `example_` prefix, runs a greeting orchestration and prints `Hello, Duroxide!`. It uses a new instance ID on each run.

The standalone example below uses the connection URL in the code and the fixed instance ID `order-42`. Use a fresh instance ID when repeating it against the same test database.

```rust
use std::sync::Arc;
use std::time::Duration;
use duroxide::{
    ActivityContext, Client, OrchestrationContext, OrchestrationRegistry, OrchestrationStatus,
};
use duroxide::runtime::{self, registry::ActivityRegistry};
use duroxide_mysql_tidb::MysqlProvider;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Works with MySQL 8.0+ (port 3306) or TiDB (port 4000)
    let store = Arc::new(
        MysqlProvider::new("mysql://root:password@127.0.0.1:3306/duroxide").await?,
    );

    let activities = ActivityRegistry::builder()
        .register("Charge", |_ctx: ActivityContext, order_id: String| async move {
            Ok(format!("receipt:{order_id}"))
        })
        .build();

    let orchestrations = OrchestrationRegistry::builder()
        .register("Checkout", |ctx: OrchestrationContext, order_id: String| async move {
            let receipt = ctx.schedule_activity("Charge", order_id).await?;
            Ok(receipt)
        })
        .build();

    let rt = runtime::Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store);

    client.start_orchestration("order-42", "Checkout", "42").await?;
    match client.wait_for_orchestration("order-42", Duration::from_secs(5)).await? {
        OrchestrationStatus::Completed { output, .. } => assert_eq!(output, "receipt:42"),
        other => panic!("unexpected status: {other:?}"),
    }

    rt.shutdown(None).await;
    Ok(())
}
```

## Custom Pool, mTLS, and External Schema Migrations

Use `MysqlProviderConfig` (or `MysqlProvider::from_pool`) when connecting with client certificates, custom pool sizing, table prefixes, or externally managed DDL:

```rust,no_run
use std::time::Duration;
use duroxide_mysql_tidb::{
    MySqlConnectOptions, MySqlSslMode, MysqlProvider, MysqlProviderConfig, schema_ddl,
};

# async fn configure() -> Result<(), Box<dyn std::error::Error>> {
// Export canonical DDL for your external schema migration tool:
let ddl: String = schema_ddl("orders_")?;
println!("{ddl}");

let connect_opts = MySqlConnectOptions::new()
    .host("db.example.internal")
    .port(4000)
    .database("workflows")
    .username("app_user")
    .ssl_mode(MySqlSslMode::VerifyIdentity)
    .ssl_ca("/etc/ssl/certs/ca-bundle.crt")
    .ssl_client_cert("/var/run/secrets/tls.crt")
    .ssl_client_key("/var/run/secrets/tls.key");

let config = MysqlProviderConfig::from_connect_options(connect_opts)
    .table_prefix("orders_")
    .max_connections(24)
    .acquire_timeout(Duration::from_secs(10))
    .auto_migrate(false); // Tables are pre-provisioned externally

let provider = MysqlProvider::new_with_config(config).await?;
# let _ = provider;
# Ok(())
# }
```

For a deployment that requires TLS, SQLx can complete password authentication inside the encrypted connection. To omit the RSA exchange backend while keeping Rustls, use the following dependency and configure `VerifyIdentity` and the trusted CA as above.

```toml
duroxide-mysql-tidb = { version = "0.2", default-features = false, features = ["tls-rustls-ring"] }
```

### Dynamic Pool Resolution (DNS SRV, Proxy Rotation, and TLS Reloads)

When an external connection manager owns multiple per-host `MySqlPool`s (for example, DNS SRV discovery, proxy rotation, or rotating mTLS/credentials), avoid pinning a single startup pool via `from_pool`. Use `MysqlProvider::from_pool_fn` (or implement `PoolResolver`) so every storage operation resolves a currently live pool:

```rust,no_run
use std::sync::Arc;
use duroxide_mysql_tidb::{MySqlPool, MysqlProvider};

# async fn configure(pick_pool: impl Fn() -> Result<MySqlPool, String> + Send + Sync + 'static)
# -> Result<(), Box<dyn std::error::Error>> {
let provider = Arc::new(
    MysqlProvider::from_pool_fn(pick_pool, "orders_", false).await?,
);
# let _ = provider;
# Ok(())
# }
```

If the resolver returns `Err`, `MysqlProvider` surfaces a retryable `ProviderError` so the Duroxide runtime backs off and retries until a healthy pool is available.

### Pool and queue tuning

- Provider-managed pools use `READ COMMITTED` by default to reduce InnoDB gap locking during queue claims. With `from_pool` or a resolver, the caller owns session setup. Apply the desired isolation level to **every new connection** and point all pools at the same logical database and table prefix.
- The default pool limit is 16 connections per provider-managed pool. Size all replicas together against the database connection limit. A larger candidate window can help when dispatchers repeatedly contend for the same visible rows. The default is 8 and the supported range is 1–64. Use `MysqlProviderConfig::candidate_batch_size` for a provider-managed pool or `MysqlProvider::with_candidate_batch_size` for an external pool.
- If an orchestration poll cannot claim any instance in a full window, the next poll continues past that window and wraps around. This lets unrelated work proceed while events wait for their target workflows to start. A successful claim resets polling to the oldest visible message.
- For externally managed schemas, apply `schema_ddl(prefix)` before starting workers with `auto_migrate(false)`. Use the same prefix on every pool that serves that workload. This mode skips startup DDL and allows a resolver to initialize before a pool is available.
- Both SQL and memory fetches short-poll. The runtime dispatcher controls idle polling intervals. To inspect internal acknowledgement retries, enable the `duroxide_mysql_tidb::provider=debug` tracing filter in your application's subscriber.

## In-Memory Provider (`memory` Feature)

Enable the optional `memory` feature to use `MemoryProvider` — a zero-C, pure-Rust in-memory implementation of `Provider` and `ProviderAdmin` for fast unit and integration tests without MySQL, TiDB, or SQLite:

```toml
[dev-dependencies]
duroxide-mysql-tidb = { version = "0.2", default-features = false, features = ["memory"] }
```

```rust,no_run
# #[cfg(feature = "memory")]
# fn example() {
use std::sync::Arc;
use duroxide_mysql_tidb::MemoryProvider;

let store = Arc::new(MemoryProvider::new());
# let _ = store;
# }
```

## Testing Against MySQL 8.0 and TiDB

Unit, doc, and in-memory provider validation tests run without a database:

```bash
cargo test --lib --all-features
cargo test --doc --all-features
cargo test --test memory_provider_validations --features memory
```

To run the full **234-test** Duroxide provider validation suite plus runtime scenario tests against a live MySQL 8.0 or TiDB instance, set `DUROXIDE_MYSQL_TEST_URL` (and `DUROXIDE_MYSQL_REQUIRE_DB=1` to fail if unset):

```bash
# Against MySQL 8.0
docker run -d --name dx-mysql -p 127.0.0.1:33306:3306 \
  -e MYSQL_ROOT_PASSWORD=testpass -e MYSQL_DATABASE=duroxide_test \
  mysql:8.0 --max-connections=500

DUROXIDE_MYSQL_REQUIRE_DB=1 \
DUROXIDE_MYSQL_TEST_URL="mysql://root:testpass@127.0.0.1:33306/duroxide_test" \
cargo test --all-features -- --test-threads=6

# Against TiDB
docker run -d --name dx-tidb -p 127.0.0.1:34000:4000 pingcap/tidb:v8.5.3
mysql -h 127.0.0.1 -P 34000 -u root -e "CREATE DATABASE IF NOT EXISTS duroxide_test;"

DUROXIDE_MYSQL_REQUIRE_DB=1 \
DUROXIDE_MYSQL_TEST_URL="mysql://root@127.0.0.1:34000/duroxide_test" \
cargo test --all-features -- --test-threads=6
```

## Releasing

Releases are published automatically to crates.io and GitHub Releases by [`.github/workflows/release.yml`](.github/workflows/release.yml) whenever a `v*.*.*` tag is pushed (after passing lint, unit/doc tests, `cargo package --locked`, and live MySQL 8.0 + TiDB conformance):

```bash
# Update CHANGELOG.md, then bump version, verify, commit, tag, and push:
./scripts/release.sh 0.1.1 --push
```

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
