//! Durable delayed HTTP callbacks: "call this URL later". See the README.
mod api;
pub mod config;
mod cron;
mod memory_store;
mod redis_store;
pub mod store;
pub mod telemetry;
mod worker;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use anyhow::Result;
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{info, warn};

use crate::{config::Config, store::*, telemetry::Metrics};

/// How long shutdown waits for calls in flight. Any still running are made again once their lease ends.
const DRAIN: Duration = Duration::from_secs(25);

/// A running service. `stop` it, then await `done`.
pub struct Service {
    pub address: SocketAddr,
    pub stop: CancellationToken,
    pub done: JoinHandle<()>,
}

pub async fn start(config: Config) -> Result<Service> {
    let store: Arc<dyn Store> = match &config.redis {
        Some(redis) => Arc::new(redis_store::RedisStore::new(redis, &config.redis_prefix, config.detailed_metrics.then(telemetry::store_duration))?),
        None => {
            warn!("Storage is InMemory: jobs are lost on restart. Set Scheduler__Storage=Redis to keep them");
            Arc::new(memory_store::MemoryStore::default())
        }
    };
    while let Err(error) = apply_config_jobs(&config, &*store).await {
        warn!("Waiting for the job store: {error:#}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    let listener = match TcpListener::bind(("::", config.port)).await {
        Ok(listener) => listener,
        Err(_) => TcpListener::bind(("0.0.0.0", config.port)).await?, // no IPv6
    };
    let address = listener.local_addr()?;
    let (config, stop, tasks) = (Arc::new(config), CancellationToken::new(), TaskTracker::new());
    let client = reqwest::Client::builder().build()?;
    let metrics = Metrics::new(&store, config.detailed_metrics);
    worker::Worker { store: store.clone(), config: config.clone(), client, metrics, stop: stop.clone(), tasks: tasks.clone() }.start();
    let app = api::router(api::App { store, config, stop: stop.clone() });
    info!("Listening on {address}");

    let stopped = stop.clone();
    let done = tokio::spawn(async move {
        let server = axum::serve(listener, app).with_graceful_shutdown(stopped.clone().cancelled_owned()).into_future();
        let server = tokio::spawn(server);
        stopped.cancelled().await;
        tasks.close();
        let _ = tokio::time::timeout(DRAIN, async { tokio::join!(tasks.wait(), server) }).await;
    });
    Ok(Service { address, stop, done })
}

/// Upserts the `Jobs` config, and removes jobs an earlier start registered from config that are no longer in it.
async fn apply_config_jobs(config: &Config, store: &dyn Store) -> Result<()> {
    let mut wanted = Vec::new();
    for job in &config.jobs {
        let call = Call {
            url: job.url.clone(),
            method: job.method.to_uppercase(),
            headers: job.headers.clone(),
            attempts: job.attempts,
            timeout: job.timeout,
            ..Default::default()
        };
        let next = cron::next(&job.cron, chrono::Utc::now().timestamp_millis())?;
        store.cron_set(&job.id, &Recurring { cron: job.cron.clone(), call }, next).await?;
        info!("Configured job {}: {} {} on {}", job.id, job.method, job.url, job.cron);
        wanted.push(job.id.clone());
    }
    if config.reconcile_config_jobs {
        for stale in store.config_ids().await?.iter().filter(|id| !wanted.contains(id)) {
            store.cron_delete(stale).await?;
            info!("Removed job {stale}: no longer in Jobs config");
        }
    }
    store.set_config_ids(&wanted).await
}
