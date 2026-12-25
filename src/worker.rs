//! Runs jobs: one loop per queue that sleeps until the next job is due, and one for recurring jobs.
use std::{sync::Arc, time::Duration};

use anyhow::Result;
use reqwest::{
    Client, Method, Response,
    header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue},
};
use tokio::{
    sync::{Semaphore, broadcast, broadcast::error::RecvError},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{Instrument, error, field, info, info_span, warn};

use crate::{
    config::Config,
    cron,
    store::*,
    telemetry::{Metrics, continue_trace},
};

/// Upper bound on a sleep, in case an event was lost.
const MAX_SLEEP: Duration = Duration::from_secs(1);
const MAX_BATCH: usize = 100;
/// A plain job: 10 retries over about 4.5 hours, the first ones quick.
const RETRY_SECONDS: [u64; 10] = [1, 5, 15, 60, 180, 600, 1200, 2400, 4800, 7200];
/// A kept-result job: the last delay repeats.
const KEPT_RETRY_SECONDS: [u64; 5] = [1, 2, 5, 10, 30];
const DEFAULT_KEPT_ATTEMPTS: u32 = 3;
/// Not forwarded, besides `Content-*`: they describe the original connection, not the callback.
const NOT_FORWARDED: [&str; 11] = [
    "host",
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authorization",
    "transfer-encoding",
    "te",
    "trailer",
    "upgrade",
    "expect",
    "accept-encoding",
];

pub struct Worker {
    pub store: Arc<dyn Store>,
    pub config: Arc<Config>,
    pub client: Client,
    pub metrics: Metrics,
    pub stop: CancellationToken,
    pub tasks: TaskTracker,
}

impl Worker {
    pub fn start(self) {
        let worker = Arc::new(self);
        let (config, tasks) = (&worker.config, &worker.tasks);
        tasks.spawn(worker.clone().run_queue(DEFAULT_QUEUE, config.worker_count));
        tasks.spawn(worker.clone().run_queue(ASYNC_QUEUE, config.async_worker_count));
        tasks.spawn(worker.clone().run_cron());
    }

    async fn run_queue(self: Arc<Self>, queue: &'static str, workers: usize) {
        let slots = Arc::new(Semaphore::new(workers));
        let mut events = self.store.events();
        loop {
            let first = tokio::select! {
                _ = self.stop.cancelled() => return,
                slot = slots.clone().acquire_owned() => slot.expect("never closed"),
            };
            // Only this loop takes slots, so the ones counted here stay free.
            let limit = 1 + slots.available_permits().min(MAX_BATCH - 1);
            let sleep = match self.store.claim(queue, limit, self.config.lease).await {
                Ok((jobs, next)) => {
                    let more = jobs.len() == limit;
                    let mut first = Some(first);
                    for job in jobs {
                        let slot = first.take().unwrap_or_else(|| slots.clone().try_acquire_owned().expect("counted above"));
                        let worker = self.clone();
                        self.tasks.spawn(async move {
                            worker.run_job(queue, job).await;
                            drop(slot);
                        });
                    }
                    if more { Duration::ZERO } else { next.unwrap_or(MAX_SLEEP) }
                }
                Err(error) => {
                    warn!("Cannot read queue {queue}: {error}");
                    MAX_SLEEP
                }
            };
            self.sleep(sleep, &mut events, queue).await;
        }
    }

    async fn run_cron(self: Arc<Self>) {
        let mut events = self.store.events();
        while !self.stop.is_cancelled() {
            let sleep = self.fire_recurring().await.unwrap_or_else(|error| {
                warn!("Cannot fire recurring jobs: {error}");
                Some(MAX_SLEEP)
            });
            self.sleep(sleep.unwrap_or(MAX_SLEEP), &mut events, CRON_EVENT).await;
        }
    }

    async fn fire_recurring(&self) -> Result<Option<Duration>> {
        let (due, mut next_due) = self.store.cron_due().await?;
        for (id, seen, recurring) in due {
            // Slots missed while nothing was running fire once, not once each.
            let next = cron::next(&recurring.cron, seen.max(chrono::Utc::now().timestamp_millis()))?;
            self.store.cron_fire(&id, seen, next, &recurring.call).await?;
            next_due = Some(Duration::ZERO); // look again for the new earliest
        }
        Ok(next_due)
    }

    async fn sleep(&self, time: Duration, events: &mut broadcast::Receiver<Arc<str>>, event: &str) {
        let woken = async {
            loop {
                match events.recv().await {
                    Ok(e) if *e == *event => return,
                    Ok(_) => {}
                    Err(RecvError::Lagged(_)) => return,
                    Err(RecvError::Closed) => std::future::pending().await,
                }
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(time.min(MAX_SLEEP)) => {}
            _ = woken => {}
            _ = self.stop.cancelled() => {}
        }
    }

    async fn run_job(&self, queue: &'static str, job: Claimed) {
        let Claimed { id, run, .. } = &job;
        let finish = match &job.call {
            Some(call) => {
                let span = info_span!("callback", otel.name = %format!("JOB {id}"), otel.kind = "client", http.request.method = %call.method,
                    url.full = %call.url, http.response.status_code = field::Empty, error.type = field::Empty, otel.status_code = field::Empty);
                let mut headers = forwarded(call);
                continue_trace(&span, &mut headers); // before anything enters the span
                let mut attempt = std::pin::pin!(self.attempt(queue, &job, call, headers).instrument(span));
                loop {
                    tokio::select! {
                        finish = &mut attempt => break finish,
                        _ = tokio::time::sleep(self.config.lease / 4) => {
                            if matches!(self.store.renew(id, *run, self.config.lease).await, Ok(false)) {
                                info!("Job {id} was deleted or taken over; dropping the call");
                                return;
                            }
                        }
                    }
                }
            }
            None => Finish::Failed("The stored job cannot be read".into()),
        };
        // The call was made, so keep trying to record it: giving up means it is made again when the lease ends.
        let none = Call::default();
        let call = job.call.as_ref().unwrap_or(&none);
        for _ in 0..60 {
            match self.store.finish(id, *run, call, &finish).await {
                Ok(true) => return,
                Ok(false) => return warn!("Job {id} was deleted or taken over before its outcome was stored"),
                Err(error) => warn!("Cannot store the outcome of job {id}: {error}"),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        error!("Gave up storing the outcome of job {id}; it will run again");
    }

    /// Makes the call and decides what happens to the job.
    async fn attempt(&self, queue: &'static str, job: &Claimed, call: &Call, headers: HeaderMap) -> Finish {
        let (id, attempt, start) = (&job.id, job.failed_attempts + 1, Instant::now());
        let outcome = self.send(call, headers).await;
        let took = start.elapsed();
        let result = outcome.error.map_or_else(|| outcome.status.to_string(), Into::into);
        info!("Callback {} {} -> {result} (job {id}, attempt {attempt})", call.method, call.url);
        let span = tracing::Span::current();
        if outcome.status > 0 {
            span.record("http.response.status_code", outcome.status);
        }
        if let Some(error) = outcome.error {
            span.record("error.type", error);
        }

        // A kept result: 2xx-4xx is the answer; 5xx, timeouts and connection errors are retried, then stored.
        // A plain job: 2xx is done, and so is 404 (the target is gone); anything else is retried, then failed.
        let kept = call.result_ttl.is_some();
        let failed = if kept {
            matches!(outcome.error, Some("Timeout" | "ConnectionError")) || (outcome.error.is_none() && outcome.status >= 500)
        } else {
            !(matches!(outcome.status, 200..=299 | 404) && !matches!(outcome.error, Some("Timeout" | "ConnectionError")))
        };
        if failed {
            span.record("otel.status_code", "ERROR");
        }
        let (delays, attempts) = if kept { (&KEPT_RETRY_SECONDS[..], DEFAULT_KEPT_ATTEMPTS) } else { (&RETRY_SECONDS[..], RETRY_SECONDS.len() as u32 + 1) };
        let attempts = call.attempts.unwrap_or(attempts);
        let retry = failed && attempt < attempts;
        let state = if retry {
            "retrying"
        } else if failed {
            "failed"
        } else {
            "succeeded"
        };
        self.metrics.callback(queue, state, job.late, took, &outcome);
        if retry {
            let seconds = delays[(attempt as usize - 1).min(delays.len() - 1)] as f64;
            return Finish::Retry { after: Duration::from_secs_f64(seconds * (1.0 + fastrand::f64() * 0.2)), error: result };
        }
        match (kept, failed) {
            (true, _) => Finish::Done(Some(outcome)),
            (false, true) => Finish::Failed(result),
            (false, false) => Finish::Done(None),
        }
    }

    async fn send(&self, call: &Call, headers: HeaderMap) -> Outcome {
        let timeout = call.timeout.map_or(self.config.callback_timeout, Duration::from_secs);
        let mut status = 0;
        let exchange = async {
            let response = match self.request(call, &headers).await {
                // Usually a pooled connection the target had just closed: try once more now rather than after a backoff.
                Err(error) => {
                    warn!("Callback {} {} had a connection error ({error}); retrying once now", call.method, call.url);
                    self.request(call, &headers).await?
                }
                ok => ok?,
            };
            status = response.status().as_u16();
            let content_type = response.headers().get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(Into::into);
            Ok::<_, reqwest::Error>((content_type, read(response, self.config.max_result_bytes).await?))
        };
        match tokio::time::timeout(timeout, exchange).await {
            Ok(Ok((content_type, Some(body)))) => Outcome { status, content_type, body, error: None },
            Ok(Ok((_, None))) => Outcome { status, error: Some("ResultTooLarge"), ..Default::default() },
            Ok(Err(_)) => Outcome { error: Some("ConnectionError"), ..Default::default() },
            Err(_) => Outcome { error: Some("Timeout"), ..Default::default() },
        }
    }

    async fn request(&self, call: &Call, headers: &HeaderMap) -> reqwest::Result<Response> {
        let method = Method::from_bytes(call.method.as_bytes()).unwrap_or(Method::POST);
        let request = self.client.request(method, &call.url).headers(headers.clone());
        // Always a body, even an empty one, so a POST carries a Content-Length.
        request.body(call.body.clone()).send().await
    }
}

/// The caller's headers and its content type (JSON when it sent none).
fn forwarded(call: &Call) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in &call.headers {
        let lower = name.to_ascii_lowercase();
        let wanted = if lower == "content-type" { !call.body.is_empty() } else { !lower.starts_with("content-") && !NOT_FORWARDED.contains(&&*lower) };
        if let (true, Ok(name), Ok(value)) = (wanted, HeaderName::from_bytes(lower.as_bytes()), HeaderValue::from_str(value)) {
            headers.append(name, value);
        }
    }
    if !call.body.is_empty() {
        headers.entry(CONTENT_TYPE).or_insert(HeaderValue::from_static("application/json"));
    }
    headers
}

/// The body, or `None` when it is larger than `max`.
async fn read(mut response: Response, max: usize) -> reqwest::Result<Option<Vec<u8>>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > max {
            return Ok(None);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Some(body))
}
