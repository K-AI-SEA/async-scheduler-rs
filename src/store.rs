//! What a job is, and the storage operations the API and the workers need. Two implementations: Redis and in-memory.
use std::{sync::Arc, time::Duration};

use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize, Serializer};
use tokio::sync::broadcast;

pub const DEFAULT_QUEUE: &str = "default";
pub const ASYNC_QUEUE: &str = "async";
/// The event that wakes the recurring-job loop. The queues' own names wake their workers.
pub const CRON_EVENT: &str = "cron";

/// The HTTP call a job makes.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Call {
    pub url: String,
    pub method: String,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default, with = "base64_bytes")]
    pub body: Vec<u8>,
    #[serde(default)]
    pub job_key: Option<String>,
    #[serde(default)]
    pub owner: String,
    /// Seconds to keep the outcome under `job_key`; `None` keeps no result.
    #[serde(default)]
    pub result_ttl: Option<u64>,
    #[serde(default)]
    pub timeout: Option<u64>,
    #[serde(default)]
    pub attempts: Option<u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Recurring {
    pub cron: String,
    pub call: Call,
}

#[derive(Clone, Copy, Debug)]
pub enum When {
    /// From now, on the store's clock.
    In(Duration),
    /// Unix milliseconds.
    At(i64),
}

pub struct Claimed {
    pub id: String,
    /// Fencing token: writes from a worker holding an older one are refused.
    pub run: u64,
    pub failed_attempts: u32,
    /// How long ago the job was due.
    pub late: Duration,
    /// `None` when the stored job cannot be read.
    pub call: Option<Call>,
}

/// The outcome of a kept-result job. `error` set means the target gave no usable answer.
#[derive(Clone, Debug, Default)]
pub struct Outcome {
    pub status: u16,
    pub content_type: Option<String>,
    pub body: Vec<u8>,
    pub error: Option<&'static str>,
}

pub enum Finish {
    Done(Option<Outcome>),
    Retry { after: Duration, error: String },
    Failed(String),
}

pub struct KeyRecord {
    pub id: String,
    pub owner: String,
    pub outcome: Option<Outcome>,
    pub state: Option<String>,
}

/// A job as the jobs API shows it. Never the headers or the body: they may carry credentials.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobView {
    pub id: String,
    pub state: String,
    pub queue: String,
    pub url: String,
    pub method: String,
    pub failed_attempts: u32,
    pub last_error: Option<String>,
    #[serde(serialize_with = "iso")]
    pub created_at: Option<i64>,
    #[serde(serialize_with = "iso")]
    pub updated_at: Option<i64>,
    #[serde(serialize_with = "iso")]
    pub next_attempt_at: Option<i64>,
}

#[derive(Clone, Copy, PartialEq)]
pub enum Listing {
    Failed,
    Retrying,
    /// Not finished and not failed so far: scheduled, waiting for a worker, or running for the first time.
    Pending,
    Succeeded,
}

/// How many jobs are due and not started, and how many each `Listing` holds.
pub struct Counts {
    pub due_default: u64,
    pub due_async: u64,
    pub failed: u64,
    pub retrying: u64,
    pub pending: u64,
    pub succeeded: u64,
}

/// Jobs or recurring entries that are due, and how long until the next one is.
pub type Due<T> = (Vec<T>, Option<Duration>);

#[async_trait]
pub trait Store: Send + Sync {
    /// Queue names, `cron` and `done:<id>`, as they happen on any replica. A hint only: readers also poll.
    fn events(&self) -> broadcast::Receiver<Arc<str>>;
    async fn ping(&self) -> Result<()>;

    /// Returns the new job's id, or the existing one when the call's `job_key` is already taken.
    async fn add(&self, queue: &str, when: When, call: &Call) -> Result<String>;
    async fn claim(&self, queue: &str, limit: usize, lease: Duration) -> Result<Due<Claimed>>;
    /// False when the job is no longer this run's: deleted, or its lease ended and another worker has it.
    async fn renew(&self, id: &str, run: u64, lease: Duration) -> Result<bool>;
    async fn finish(&self, id: &str, run: u64, call: &Call, finish: &Finish) -> Result<bool>;

    async fn by_key(&self, key: &str) -> Result<Option<KeyRecord>>;
    async fn get(&self, id: &str) -> Result<Option<JobView>>;
    async fn list(&self, which: Listing, offset: usize, limit: usize) -> Result<(u64, Vec<JobView>)>;
    async fn counts(&self) -> Result<Counts>;
    async fn delete(&self, id: &str) -> Result<bool>;
    /// `None`: no such job. `Some(false)`: not failed or waiting to retry.
    async fn retry(&self, id: &str) -> Result<Option<bool>>;

    async fn cron_set(&self, id: &str, recurring: &Recurring, next: i64) -> Result<()>;
    async fn cron_delete(&self, id: &str) -> Result<bool>;
    async fn cron_list(&self) -> Result<Vec<(String, i64, Recurring)>>;
    async fn cron_due(&self) -> Result<Due<(String, i64, Recurring)>>;
    /// Fires the slot `seen` and moves on to `next`, unless another replica already did.
    async fn cron_fire(&self, id: &str, seen: i64, next: i64, call: &Call) -> Result<bool>;
    async fn config_ids(&self) -> Result<Vec<String>>;
    async fn set_config_ids(&self, ids: &[String]) -> Result<()>;
}

pub fn iso_time(ms: i64) -> Option<String> {
    chrono::DateTime::from_timestamp_millis(ms).map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

fn iso<S: Serializer>(ms: &Option<i64>, s: S) -> Result<S::Ok, S::Error> {
    ms.and_then(iso_time).serialize(s)
}

mod base64_bytes {
    use base64::{Engine, prelude::BASE64_STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&BASE64_STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        BASE64_STANDARD.decode(String::deserialize(d)?).map_err(D::Error::custom)
    }
}
