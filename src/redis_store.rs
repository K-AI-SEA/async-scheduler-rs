//! Redis storage. The logic is in `store.lua`; this file only passes arguments and reads replies.
use std::{sync::Arc, time::Duration};

use anyhow::{Result, bail};
use async_trait::async_trait;
use futures_util::StreamExt;
use opentelemetry::{KeyValue, metrics::Histogram};
use redis::{
    Client, ConnectionAddr, ConnectionInfo, FromRedisValue, IntoConnectionInfo, RedisConnectionInfo, Script, ToRedisArgs,
    aio::{ConnectionManager, ConnectionManagerConfig},
};
use tokio::{sync::broadcast, time::Instant};
use tracing::warn;

use crate::store::*;

type Fields = Vec<Option<String>>;
const NO_ARGS: &[&str] = &[];

pub struct RedisStore {
    connection: ConnectionManager,
    script: Script,
    prefix: String,
    events: broadcast::Sender<Arc<str>>,
    /// By operation, when detailed metrics are on.
    duration: Option<Histogram<f64>>,
}

impl RedisStore {
    /// Connects in the background: `ping` says when it is up.
    pub fn new(connection_string: &str, prefix: &str, duration: Option<Histogram<f64>>) -> Result<Self> {
        let client = Client::open(connection_info(connection_string)?)?;
        // A long response timeout: a claim we stopped waiting for would still take its jobs, for a whole lease.
        let config = ConnectionManagerConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(5)))
            .set_response_timeout(Some(Duration::from_secs(30)))
            .set_max_delay(Duration::from_secs(1));
        let events = broadcast::channel(1024).0;
        tokio::spawn(listen(client.clone(), format!("{prefix}events"), events.clone()));
        Ok(Self {
            connection: ConnectionManager::new_lazy_with_config(client, config)?,
            script: Script::new(include_str!("store.lua")),
            prefix: prefix.to_owned(),
            events,
            duration,
        })
    }

    async fn run<T: FromRedisValue>(&self, operation: &'static str, args: impl ToRedisArgs) -> Result<T> {
        let mut invocation = self.script.key(&self.prefix);
        let start = Instant::now();
        let reply = invocation.arg(operation).arg(args).invoke_async(&mut self.connection.clone()).await;
        if let Some(duration) = &self.duration {
            duration.record(start.elapsed().as_secs_f64(), &[KeyValue::new("operation", operation)]);
        }
        Ok(reply?)
    }
}

/// Relays the prefix's events channel into the process, reconnecting for ever.
async fn listen(client: Client, channel: String, events: broadcast::Sender<Arc<str>>) {
    loop {
        let relay = async {
            let mut pubsub = client.get_async_pubsub().await?;
            pubsub.subscribe(&channel).await?;
            let mut messages = pubsub.on_message();
            while let Some(message) = messages.next().await {
                let _ = events.send(message.get_payload::<String>()?.into());
            }
            anyhow::Ok(())
        };
        if let Err(error) = relay.await {
            warn!("Redis events: {error}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// A `redis://` URL, or the StackExchange.Redis form the .NET service took (`host:port,password=...,ssl=true`).
fn connection_info(s: &str) -> Result<ConnectionInfo> {
    if s.contains("://") {
        return Ok(s.into_connection_info()?);
    }
    let (options, hosts): (Vec<_>, Vec<_>) = s.split(',').map(str::trim).filter(|p| !p.is_empty()).partition(|p| p.contains('='));
    let [host] = hosts[..] else { bail!("Scheduler:RedisConnectionString must name exactly one host") };
    let (host, port) = host.rsplit_once(':').unwrap_or((host, "6379"));
    let (host, port) = (host.to_owned(), port.parse()?);

    let (mut settings, mut tls) = (RedisConnectionInfo::default(), false);
    for (key, value) in options.iter().filter_map(|o| o.split_once('=')) {
        settings = match key.to_ascii_lowercase().as_str() {
            "password" => settings.set_password(value),
            "user" => settings.set_username(value),
            "defaultdatabase" => settings.set_db(value.parse()?),
            "ssl" => {
                tls = value.eq_ignore_ascii_case("true");
                settings
            }
            _ => settings, // client tuning (abortConnect, $SELECT, ...) has no meaning here
        };
    }
    let address = if tls { ConnectionAddr::TcpTls { host, port, insecure: false, tls_params: None } } else { ConnectionAddr::Tcp(host, port) };
    Ok(address.into_connection_info()?.set_redis_settings(settings))
}

fn millis(d: Duration) -> u64 {
    d.as_millis() as u64
}

fn wait(ms: i64) -> Option<Duration> {
    u64::try_from(ms).ok().map(Duration::from_millis)
}

fn text(s: Option<String>) -> Option<String> {
    s.filter(|s| !s.is_empty())
}

fn view(id: String, fields: Fields) -> Option<JobView> {
    let mut f = fields.into_iter();
    let mut next = || f.next().flatten();
    Some(JobView {
        id,
        state: next()?,
        queue: next()?,
        url: next()?,
        method: next()?,
        failed_attempts: next()?.parse().ok()?,
        last_error: text(next()),
        created_at: next()?.parse().ok(),
        updated_at: next()?.parse().ok(),
        next_attempt_at: next().and_then(|ms| ms.parse().ok()),
    })
}

/// The arguments of the script's `add`.
fn add_args(queue: &str, when: When, call: &Call) -> Result<Vec<String>> {
    let (at, delay) = match when {
        When::At(ms) => (ms.to_string(), 0),
        When::In(delay) => (String::new(), millis(delay)),
    };
    Ok(vec![
        uuid::Uuid::new_v4().to_string(),
        queue.to_owned(),
        at,
        delay.to_string(),
        serde_json::to_string(call)?,
        call.url.clone(),
        call.method.clone(),
        call.job_key.clone().unwrap_or_default(),
        call.owner.clone(),
    ])
}

fn recurring(rows: Vec<(String, i64, String)>) -> Vec<(String, i64, Recurring)> {
    rows.into_iter()
        .filter_map(|(id, at, json)| match serde_json::from_str(&json) {
            Ok(r) => Some((id, at, r)),
            Err(error) => {
                warn!("Recurring job {id} cannot be read: {error}");
                None
            }
        })
        .collect()
}

#[async_trait]
impl Store for RedisStore {
    fn events(&self) -> broadcast::Receiver<Arc<str>> {
        self.events.subscribe()
    }

    async fn ping(&self) -> Result<()> {
        Ok(redis::cmd("PING").query_async(&mut self.connection.clone()).await?)
    }

    async fn add(&self, queue: &str, when: When, call: &Call) -> Result<String> {
        self.run("add", add_args(queue, when, call)?).await
    }

    async fn claim(&self, queue: &str, limit: usize, lease: Duration) -> Result<Due<Claimed>> {
        let (next, jobs): (i64, Vec<(String, u64, u32, String, u64)>) = self.run("claim", (queue, limit, millis(lease))).await?;
        let jobs = jobs.into_iter().map(|(id, run, failed_attempts, call, late)| {
            let (late, call) = (Duration::from_millis(late), serde_json::from_str(&call).ok());
            Claimed { id, run, failed_attempts, late, call }
        });
        Ok((jobs.collect(), wait(next)))
    }

    async fn renew(&self, id: &str, run: u64, lease: Duration) -> Result<bool> {
        self.run("renew", (id, run, millis(lease))).await
    }

    async fn finish(&self, id: &str, run: u64, call: &Call, finish: &Finish) -> Result<bool> {
        let none = Outcome::default();
        let (state, error, after, outcome) = match finish {
            Finish::Done(outcome) => ("Succeeded", outcome.as_ref().and_then(|o| o.error).unwrap_or(""), 0, outcome.as_ref()),
            Finish::Retry { after, error } => ("Retrying", error.as_str(), millis(*after), None),
            Finish::Failed(error) => ("Failed", error.as_str(), 0, None),
        };
        let ttl = outcome.and(call.result_ttl).map(|s| (s * 1000).to_string()).unwrap_or_default();
        let o = outcome.unwrap_or(&none);
        let key = call.job_key.as_deref().unwrap_or("");
        let job = (id, run, state, error, after, key, &call.owner);
        self.run("finish", (job, ttl, o.status, o.content_type.as_deref().unwrap_or(""), &o.body[..])).await
    }

    async fn by_key(&self, key: &str) -> Result<Option<KeyRecord>> {
        type Row = (Option<String>, Option<String>, Option<u16>, Option<String>, Option<Vec<u8>>, Option<String>, Option<String>);
        let (id, owner, status, content_type, body, error, state): Row = self.run("by_key", key).await?;
        let error = text(error).map(|e| match e.as_str() {
            "Timeout" => "Timeout",
            "ResultTooLarge" => "ResultTooLarge",
            _ => "ConnectionError",
        });
        Ok(id.map(|id| KeyRecord {
            id,
            owner: owner.unwrap_or_default(),
            outcome: status.map(|status| Outcome { status, content_type: text(content_type), body: body.unwrap_or_default(), error }),
            state,
        }))
    }

    async fn get(&self, id: &str) -> Result<Option<JobView>> {
        Ok(view(id.to_owned(), self.run("get", id).await?))
    }

    async fn list(&self, which: Listing, offset: usize, limit: usize) -> Result<(u64, Vec<JobView>)> {
        let which = match which {
            Listing::Failed => "failed",
            Listing::Retrying => "retrying",
            Listing::Succeeded => "succeeded",
            Listing::Pending => "",
        };
        let (total, rows): (u64, Vec<(String, Fields)>) =
            if which.is_empty() { self.run("list_pending", (offset, limit)).await? } else { self.run("list", (which, offset, limit)).await? };
        Ok((total, rows.into_iter().filter_map(|(id, fields)| view(id, fields)).collect()))
    }

    async fn counts(&self) -> Result<Counts> {
        let (due_default, due_async, failed, retrying, pending, succeeded) = self.run("counts", NO_ARGS).await?;
        Ok(Counts { due_default, due_async, failed, retrying, pending, succeeded })
    }

    async fn delete(&self, id: &str) -> Result<bool> {
        self.run("delete", id).await
    }

    async fn retry(&self, id: &str) -> Result<Option<bool>> {
        let reply: i64 = self.run("retry", id).await?;
        Ok((reply >= 0).then_some(reply == 1))
    }

    async fn cron_set(&self, id: &str, recurring: &Recurring, next: i64) -> Result<()> {
        self.run("cron_set", (id, serde_json::to_string(recurring)?, next)).await
    }

    async fn cron_delete(&self, id: &str) -> Result<bool> {
        self.run("cron_delete", id).await
    }

    async fn cron_list(&self) -> Result<Vec<(String, i64, Recurring)>> {
        Ok(recurring(self.run("cron_list", NO_ARGS).await?))
    }

    async fn cron_due(&self) -> Result<Due<(String, i64, Recurring)>> {
        let (next, rows) = self.run("cron_due", NO_ARGS).await?;
        Ok((recurring(rows), wait(next)))
    }

    async fn cron_fire(&self, id: &str, seen: i64, next: i64, call: &Call) -> Result<bool> {
        self.run("cron_fire", (id, seen, next, add_args(DEFAULT_QUEUE, When::At(seen), call)?)).await
    }

    async fn config_ids(&self) -> Result<Vec<String>> {
        self.run("config_ids", NO_ARGS).await
    }

    async fn set_config_ids(&self, ids: &[String]) -> Result<()> {
        self.run("set_config_ids", ids).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stackexchange_connection_strings_are_understood() {
        let plain = connection_info("redis-db:6380,abortConnect=false,$SELECT=").unwrap();
        assert_eq!(plain.addr(), &ConnectionAddr::Tcp("redis-db".into(), 6380));
        let tls = connection_info("r,password=a=b,ssl=True,defaultDatabase=2").unwrap();
        assert!(matches!(tls.addr(), ConnectionAddr::TcpTls { port: 6379, .. }));
        assert_eq!((tls.redis_settings().password(), tls.redis_settings().db()), (Some("a=b"), 2));
        assert!(connection_info("a:1,b:2").is_err());
    }
}
