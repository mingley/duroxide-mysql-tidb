use std::sync::Arc;
use std::time::Duration;

use duroxide::runtime::{Runtime, registry::ActivityRegistry};
use duroxide::{
    ActivityContext, Client, OrchestrationContext, OrchestrationRegistry, OrchestrationStatus,
};
use duroxide_mysql_tidb::MysqlProvider;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let url = std::env::var("DATABASE_URL")?;
    let store = Arc::new(MysqlProvider::new_with_prefix(&url, "example_").await?);
    let activities = ActivityRegistry::builder()
        .register("Greet", |_: ActivityContext, name: String| async move {
            Ok(format!("Hello, {name}!"))
        })
        .build();
    let orchestrations = OrchestrationRegistry::builder()
        .register(
            "Greeting",
            |ctx: OrchestrationContext, name: String| async move {
                ctx.schedule_activity("Greet", name).await
            },
        )
        .build();

    let runtime = Runtime::start_with_store(store.clone(), activities, orchestrations).await;
    let client = Client::new(store);
    let instance = format!("greeting-{}", uuid::Uuid::new_v4());
    let result = async {
        client
            .start_orchestration(&instance, "Greeting", "Duroxide")
            .await?;
        match client
            .wait_for_orchestration(&instance, Duration::from_secs(10))
            .await?
        {
            OrchestrationStatus::Completed { output, .. } => Ok(output),
            status => anyhow::bail!("unexpected status for {instance}: {status:?}"),
        }
    }
    .await;
    runtime.shutdown(None).await;
    println!("{}", result?);
    Ok(())
}
