//! In-memory storage for the quick start and tests: one lock, plain scans. Jobs are lost on restart.
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::broadcast;

use crate::store::*;

const DAY: i64 = 86_400_000;

struct Job {
    view: JobView,
    call: Option<Call>,
    run: u64,
    /// When it is due or, for a running job, when its lease ends.
    due: Option<i64>,
    expires: i64,
}

impl Job {
    fn is_in(&self, which: Listing, now: i64) -> bool {
        let retrying = self.view.failed_attempts > 0 && self.due.is_some();
        self.expires > now
            && match which {
                Listing::Failed => self.view.state == "Failed",
                Listing::Retrying => retrying,
                Listing::Pending => self.due.is_some() && !retrying,
                Listing::Succeeded => self.view.state == "Succeeded",
            }
    }
}

struct Key {
    id: String,
    owner: String,
    outcome: Option<Outcome>,
    expires: i64,
}

#[derive(Default)]
struct Data {
    jobs: HashMap<String, Job>,
    keys: HashMap<String, Key>,
    cron: BTreeMap<String, (i64, Recurring)>,
    config_ids: Vec<String>,
}

pub struct MemoryStore {
    data: Mutex<Data>,
    events: broadcast::Sender<Arc<str>>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self { data: Mutex::default(), events: broadcast::channel(1024).0 }
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn until(times: impl Iterator<Item = i64>) -> Option<Duration> {
    times.min().map(|at| Duration::from_millis((at - now()).max(0) as u64))
}

impl MemoryStore {
    fn data(&self) -> MutexGuard<'_, Data> {
        self.data.lock().expect("a store operation panicked")
    }

    fn emit(&self, event: &str) {
        let _ = self.events.send(event.into());
    }

    fn insert(&self, data: &mut Data, queue: &str, when: When, call: &Call) -> String {
        let now = now();
        let at = match when {
            When::At(ms) => ms,
            When::In(delay) => now + delay.as_millis() as i64,
        };
        let id = uuid::Uuid::new_v4().to_string();
        if let Some(key) = &call.job_key {
            if let Some(existing) = data.keys.get(key).filter(|k| k.expires > now) {
                return existing.id.clone();
            }
            let expires = DAY + at.max(now);
            data.keys.insert(key.clone(), Key { id: id.clone(), owner: call.owner.clone(), outcome: None, expires });
        }
        let view = JobView {
            id: id.clone(),
            state: if at > now { "Scheduled" } else { "Enqueued" }.into(),
            queue: queue.into(),
            url: call.url.clone(),
            method: call.method.clone(),
            created_at: Some(now),
            updated_at: Some(now),
            next_attempt_at: Some(at),
            ..Default::default()
        };
        data.jobs.insert(id.clone(), Job { view, call: Some(call.clone()), run: 0, due: Some(at), expires: i64::MAX });
        self.emit(queue);
        id
    }
}

#[async_trait]
impl Store for MemoryStore {
    fn events(&self) -> broadcast::Receiver<Arc<str>> {
        self.events.subscribe()
    }

    async fn ping(&self) -> Result<()> {
        Ok(())
    }

    async fn add(&self, queue: &str, when: When, call: &Call) -> Result<String> {
        Ok(self.insert(&mut self.data(), queue, when, call))
    }

    async fn claim(&self, queue: &str, limit: usize, lease: Duration) -> Result<Due<Claimed>> {
        let (mut data, now) = (self.data(), now());
        data.jobs.retain(|_, j| j.expires > now);
        data.keys.retain(|_, k| k.expires > now);
        let mut due: Vec<&mut Job> = data.jobs.values_mut().filter(|j| j.view.queue == queue && j.due.is_some_and(|at| at <= now)).collect();
        due.sort_by_key(|j| j.due);
        let claimed = due.into_iter().take(limit).map(|job| {
            job.run += 1;
            job.due = Some(now + lease.as_millis() as i64);
            job.view.state = "Processing".into();
            job.view.updated_at = Some(now);
            let late = Duration::from_millis((now - job.view.next_attempt_at.unwrap_or(now)).max(0) as u64);
            Claimed { id: job.view.id.clone(), run: job.run, failed_attempts: job.view.failed_attempts, late, call: job.call.clone() }
        });
        let claimed = claimed.collect();
        Ok((claimed, until(data.jobs.values().filter(|j| j.view.queue == queue).filter_map(|j| j.due))))
    }

    async fn renew(&self, id: &str, run: u64, lease: Duration) -> Result<bool> {
        let mut data = self.data();
        let job = data.jobs.get_mut(id).filter(|j| j.run == run);
        Ok(job.map(|j| j.due = Some(now() + lease.as_millis() as i64)).is_some())
    }

    async fn finish(&self, id: &str, run: u64, call: &Call, finish: &Finish) -> Result<bool> {
        let (mut data, now) = (self.data(), now());
        let Some(job) = data.jobs.get_mut(id).filter(|j| j.run == run) else { return Ok(false) };
        job.run += 1;
        job.view.updated_at = Some(now);
        (job.due, job.view.next_attempt_at) = (None, None);
        match finish {
            Finish::Retry { after, error } => {
                let at = Some(now + after.as_millis() as i64);
                (job.due, job.view.next_attempt_at) = (at, at);
                job.view.state = "Retrying".into();
                job.view.last_error = Some(error.clone());
                job.view.failed_attempts += 1;
                self.emit(&job.view.queue);
                return Ok(true);
            }
            Finish::Failed(error) => {
                job.view.state = "Failed".into();
                job.view.last_error = Some(error.clone());
                job.view.failed_attempts += 1;
                job.expires = now + 30 * DAY;
            }
            Finish::Done(outcome) => {
                job.view.state = "Succeeded".into();
                job.view.last_error = outcome.as_ref().and_then(|o| o.error).map(Into::into);
                job.call = None;
                job.expires = now + DAY;
                if let (Some(outcome), Some(key), Some(ttl)) = (outcome, &call.job_key, call.result_ttl) {
                    let key_data = Key { id: id.into(), owner: call.owner.clone(), outcome: Some(outcome.clone()), expires: now + ttl as i64 * 1000 };
                    data.keys.insert(key.clone(), key_data);
                }
            }
        }
        self.emit(&format!("done:{id}"));
        Ok(true)
    }

    async fn by_key(&self, key: &str) -> Result<Option<KeyRecord>> {
        let data = self.data();
        Ok(data.keys.get(key).filter(|k| k.expires > now()).map(|k| KeyRecord {
            id: k.id.clone(),
            owner: k.owner.clone(),
            outcome: k.outcome.clone(),
            state: data.jobs.get(&k.id).map(|j| j.view.state.clone()),
        }))
    }

    async fn get(&self, id: &str) -> Result<Option<JobView>> {
        Ok(self.data().jobs.get(id).map(|j| j.view.clone()))
    }

    async fn list(&self, which: Listing, offset: usize, limit: usize) -> Result<(u64, Vec<JobView>)> {
        let (data, now) = (self.data(), now());
        let mut jobs: Vec<&Job> = data.jobs.values().filter(|j| j.is_in(which, now)).collect();
        match which {
            Listing::Pending => jobs.sort_by_key(|j| j.due),
            _ => jobs.sort_by_key(|j| std::cmp::Reverse(j.view.updated_at)),
        }
        Ok((jobs.len() as u64, jobs.into_iter().skip(offset).take(limit).map(|j| j.view.clone()).collect()))
    }

    async fn counts(&self) -> Result<Counts> {
        let (data, now) = (self.data(), now());
        let count = |wanted: &dyn Fn(&Job) -> bool| data.jobs.values().filter(|j| wanted(j)).count() as u64;
        let due = |queue| count(&|j| j.view.queue == queue && j.due.is_some_and(|at| at <= now));
        Ok(Counts {
            due_default: due(DEFAULT_QUEUE),
            due_async: due(ASYNC_QUEUE),
            failed: count(&|j| j.is_in(Listing::Failed, now)),
            retrying: count(&|j| j.is_in(Listing::Retrying, now)),
            pending: count(&|j| j.is_in(Listing::Pending, now)),
            succeeded: count(&|j| j.is_in(Listing::Succeeded, now)),
        })
    }

    async fn delete(&self, id: &str) -> Result<bool> {
        let mut data = self.data();
        let Some(job) = data.jobs.get_mut(id) else { return Ok(false) };
        job.run += 1;
        (job.due, job.call, job.view.next_attempt_at) = (None, None, None);
        job.view.state = "Deleted".into();
        job.expires = now() + DAY;
        self.emit(&format!("done:{id}"));
        Ok(true)
    }

    async fn retry(&self, id: &str) -> Result<Option<bool>> {
        let (mut data, now) = (self.data(), now());
        let Some(job) = data.jobs.get_mut(id) else { return Ok(None) };
        if !matches!(job.view.state.as_str(), "Failed" | "Retrying") {
            return Ok(Some(false));
        }
        job.run += 1;
        (job.due, job.view.next_attempt_at) = (Some(now), Some(now));
        job.view.state = "Enqueued".into();
        job.view.failed_attempts = 0;
        job.expires = i64::MAX;
        self.emit(&job.view.queue);
        Ok(Some(true))
    }

    async fn cron_set(&self, id: &str, recurring: &Recurring, next: i64) -> Result<()> {
        let mut data = self.data();
        let next = data.cron.get(id).filter(|(_, old)| old.cron == recurring.cron).map_or(next, |(at, _)| *at);
        data.cron.insert(id.into(), (next, recurring.clone()));
        self.emit(CRON_EVENT);
        Ok(())
    }

    async fn cron_delete(&self, id: &str) -> Result<bool> {
        Ok(self.data().cron.remove(id).is_some())
    }

    async fn cron_list(&self) -> Result<Vec<(String, i64, Recurring)>> {
        let mut all: Vec<_> = self.data().cron.iter().map(|(id, (at, r))| (id.clone(), *at, r.clone())).collect();
        all.sort_by_key(|(_, at, _)| *at);
        Ok(all)
    }

    async fn cron_due(&self) -> Result<Due<(String, i64, Recurring)>> {
        let mut all = self.cron_list().await?;
        let next = until(all.iter().map(|(_, at, _)| *at));
        all.retain(|(_, at, _)| *at <= now());
        Ok((all, next))
    }

    async fn cron_fire(&self, id: &str, seen: i64, next: i64, call: &Call) -> Result<bool> {
        let mut data = self.data();
        let Some(slot) = data.cron.get_mut(id).filter(|(at, _)| *at == seen) else { return Ok(false) };
        slot.0 = next;
        self.insert(&mut data, DEFAULT_QUEUE, When::At(seen), call);
        Ok(true)
    }

    async fn config_ids(&self) -> Result<Vec<String>> {
        Ok(self.data().config_ids.clone())
    }

    async fn set_config_ids(&self, ids: &[String]) -> Result<()> {
        self.data().config_ids = ids.to_vec();
        Ok(())
    }
}
