//! The service over HTTP with a real receiver. Every test runs on the in-memory store and, when `TEST_REDIS` names one
//! (e.g. `localhost:6379`), on Redis too.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_scheduler::{
    Service,
    config::{Config, Settings},
};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use reqwest::Client;
use serde_json::{Value, json};

#[derive(Clone)]
struct Hit {
    at: DateTime<Utc>,
    method: Method,
    path: String,
    headers: HeaderMap,
    body: Bytes,
}

type Hits = Arc<Mutex<Vec<Hit>>>;

/// Answers by path: /status/<code>, /slow/<ms>, /big/<bytes>, /flaky (503 once, then 200), anything else 200 "ok".
async fn receive(State(hits): State<Hits>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    let path = uri.path_and_query().unwrap().to_string();
    let seen = {
        let mut hits = hits.lock().unwrap();
        hits.push(Hit { at: Utc::now(), method, path: path.clone(), headers, body });
        hits.iter().filter(|h| h.path == path).count()
    };
    let parts: Vec<&str> = path.split('/').collect();
    let number = || parts[2].parse::<u64>().unwrap();
    match parts[1] {
        "status" => (StatusCode::from_u16(number() as u16).unwrap(), "answer").into_response(),
        "slow" => {
            tokio::time::sleep(Duration::from_millis(number())).await;
            "slow".into_response()
        }
        "big" => vec![b'x'; number() as usize].into_response(),
        "flaky" if seen == 1 => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        "csv" => ([("content-type", "text/csv")], "a,b").into_response(),
        _ => "ok".into_response(),
    }
}

struct Test {
    service: Service,
    api: String,
    target: String,
    hits: Hits,
    http: Client,
    settings: Vec<(String, String)>,
}

impl Test {
    async fn start(redis: Option<&str>, extra: &[(&str, &str)]) -> Self {
        let hits = Hits::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(receive).with_state(hits.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut settings = vec![("ASPNETCORE_HTTP_PORTS".to_owned(), "0".to_owned())];
        if let Some(redis) = redis {
            settings.push(("Scheduler__Storage".into(), "Redis".into()));
            settings.push(("Scheduler__RedisConnectionString".into(), redis.into()));
            settings.push(("Scheduler__RedisPrefix".into(), format!("test:{}:{{jobs}}:", uuid::Uuid::new_v4())));
        }
        settings.extend(extra.iter().map(|(k, v)| (k.to_string(), v.replace("TARGET", &target))));
        let service = run(&settings).await;
        let api = format!("http://localhost:{}", service.address.port());
        Self { service, api, target, hits, http: Client::new(), settings }
    }

    /// Stops the service and starts it again on the same store, with some settings replaced (an empty value clears one).
    async fn restart(&mut self, changes: &[(&str, &str)]) {
        self.service.stop.cancel();
        (&mut self.service.done).await.unwrap();
        for (key, value) in changes {
            self.settings.retain(|(k, _)| k != key);
            if !value.is_empty() {
                self.settings.push((key.to_string(), value.to_string()));
            }
        }
        self.service = run(&self.settings).await;
        self.api = format!("http://localhost:{}", self.service.address.port());
    }

    async fn call(&self, method: Method, path: &str) -> (StatusCode, HeaderMap, String) {
        let response = self.http.request(method, format!("{}{path}", self.api)).send().await.unwrap();
        (response.status(), response.headers().clone(), response.text().await.unwrap())
    }

    async fn get(&self, path: &str) -> (StatusCode, HeaderMap, String) {
        self.call(Method::GET, path).await
    }

    async fn json(&self, path: &str) -> Value {
        serde_json::from_str(&self.get(path).await.2).unwrap()
    }

    fn url(&self, route: &str, path: &str, query: &str) -> String {
        let destination: String = form_urlencoded::byte_serialize(format!("{}{path}", self.target).as_bytes()).collect();
        format!("{}/v1/jobs/http/{route}?destinationUrl={destination}{query}", self.api)
    }

    async fn enqueue(&self, path: &str, query: &str) -> String {
        let response = self.http.post(self.url("enqueue", path, query)).body("{}").send().await.unwrap();
        assert_eq!(response.status(), 200);
        text(response).await
    }

    fn hits(&self, path: &str) -> Vec<Hit> {
        self.hits.lock().unwrap().iter().filter(|h| h.path == path).cloned().collect()
    }

    async fn wait_for(&self, path: &str, count: usize) -> Vec<Hit> {
        until(&format!("{count} x {path}"), async || Some(self.hits(path)).filter(|h| h.len() >= count)).await
    }

    async fn wait_for_state(&self, id: &str, state: &str) -> Value {
        until(state, async || Some(self.json(&format!("/v1/jobs/background/{id}")).await).filter(|j| j["state"] == state)).await
    }
}

async fn run(settings: &[(String, String)]) -> Service {
    let mut all = Settings::default();
    settings.iter().for_each(|(k, v)| all.set(k, v.as_str()));
    async_scheduler::start(Config::parse(&all).unwrap()).await.unwrap()
}

async fn until<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(value) = check().await {
            return value;
        }
        assert!(Instant::now() < end, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A JSON string body, such as a job id.
async fn text(response: reqwest::Response) -> String {
    serde_json::from_slice(&response.bytes().await.unwrap()).unwrap()
}

async fn pause(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

/// `name(settings) |t| { ... }` becomes a test per store.
macro_rules! tests {
    ($($name:ident($($key:literal = $value:literal),*) |$t:ident| $body:block)*) => {
        $(async fn $name(redis: Option<&str>) {
            #[allow(unused_mut)]
            let mut $t = Test::start(redis, &[$(($key, $value)),*]).await;
            $body
        })*
        mod memory { $(#[tokio::test] async fn $name() { super::$name(None).await })* }
        mod redis { $(#[tokio::test] async fn $name() {
            match std::env::var("TEST_REDIS") {
                Ok(redis) => super::$name(Some(&redis)).await,
                Err(_) => eprintln!("TEST_REDIS is not set: skipped"),
            }
        })* }
    };
}

tests! {
    a_callback_carries_the_body_headers_and_method() |t| {
        let request = t.http.put(t.url("enqueue", "/a?x=1%262", "&method=put")).header("X-Demo", "1").header("Content-Type", "text/plain").body("hi");
        assert_eq!(request.send().await.unwrap().status(), 405); // the API itself is POST
        let request = t.http.post(t.url("enqueue", "/a?x=1%262", "&method=put")).header("X-Demo", "1").header("Content-Type", "text/plain").body("hi");
        assert_eq!(request.send().await.unwrap().status(), 200);
        let hit = &t.wait_for("/a?x=1%262", 1).await[0];
        assert_eq!((hit.method.as_str(), &hit.body[..], &hit.headers["x-demo"], &hit.headers["content-type"]), ("PUT", &b"hi"[..], &"1".parse().unwrap(), &"text/plain".parse().unwrap()));
        assert_eq!(hit.headers["host"], t.target.strip_prefix("http://").unwrap());
    }

    a_body_without_a_content_type_is_json() |t| {
        t.enqueue("/a", "").await;
        assert_eq!(t.wait_for("/a", 1).await[0].headers["content-type"], "application/json");
    }

    a_twice_escaped_destination_is_understood() |t| {
        let twice = format!("{}/v1/jobs/http/enqueue?DESTINATIONURL={}", t.api, t.target.replace(':', "%253A").replace('/', "%252F") + "%252Fa");
        assert_eq!(t.http.post(twice).send().await.unwrap().status(), 200);
        t.wait_for("/a", 1).await;
    }

    delayed_jobs_are_never_early_and_only_just_late() |t| {
        let mut due = HashMap::new();
        for i in 0..20i64 {
            let at = Utc::now() + chrono::Duration::milliseconds(700 + i * 37);
            let time = at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
            let response = t.http.post(t.url("schedule", &format!("/at/{i}"), &format!("&scheduledTime={time}"))).send().await.unwrap();
            assert_eq!(response.status(), 200);
            due.insert(i, at);
        }
        let before = Utc::now();
        t.enqueue("/delayed", "&delay=1").await;
        assert!((t.wait_for("/delayed", 1).await[0].at - before).num_milliseconds() >= 1000);
        for (i, at) in due {
            let late = (t.wait_for(&format!("/at/{i}"), 1).await[0].at - at).num_microseconds().unwrap();
            assert!((0..250_000).contains(&late), "{late} us");
        }
    }

    a_sooner_job_wakes_the_queue() |t| {
        t.enqueue("/later", "&delay=600").await;
        pause(100).await;
        let start = Instant::now();
        t.enqueue("/now", "").await;
        t.wait_for("/now", 1).await;
        assert!(start.elapsed() < Duration::from_millis(500));
        assert!(t.hits("/later").is_empty());
    }

    a_failed_callback_is_retried_and_404_is_done() |t| {
        let gone = t.enqueue("/status/404", "").await;
        t.enqueue("/flaky", "").await;
        t.wait_for("/flaky", 2).await;
        t.wait_for_state(&gone, "Succeeded").await;
        assert_eq!(t.hits("/status/404").len(), 1);
    }

    the_jobs_api_lists_retries_and_deletes() |t| {
        let id = t.enqueue("/status/500", "").await;
        let job = t.wait_for_state(&id, "Retrying").await;
        assert_eq!((&job["failedAttempts"], &job["lastError"], &job["method"]), (&json!(1), &json!("500"), &json!("POST")));
        assert!(job["nextAttemptAt"].as_str().unwrap() > job["updatedAt"].as_str().unwrap());
        assert!(job.get("headers").is_none() && job.get("body").is_none());

        let list = t.json("/v1/jobs/background?state=retrying").await;
        assert_eq!((&list["total"], &list["jobs"][0]["id"]), (&json!(1), &json!(id)));
        assert_eq!(t.json("/v1/jobs/background").await, json!({ "total": 0, "jobs": [] }));
        assert_eq!(t.get("/v1/jobs/background?state=x").await.0, 400);

        assert_eq!(t.call(Method::POST, &format!("/v1/jobs/background/{id}/retry")).await.0, 200);
        t.wait_for("/status/500", 2).await;
        t.wait_for_state(&id, "Retrying").await;

        assert_eq!(t.call(Method::DELETE, &format!("/v1/jobs/background/{id}")).await.0, 200);
        assert_eq!(t.call(Method::POST, &format!("/v1/jobs/background/{id}/retry")).await.0, 409);
        assert_eq!(t.json("/v1/jobs/background?state=retrying").await["total"], 0);
        for (method, path) in [(Method::GET, "nope"), (Method::DELETE, "nope"), (Method::POST, "nope/retry")] {
            assert_eq!(t.call(method, &format!("/v1/jobs/background/{path}")).await.0, 404);
        }
        let calls = t.hits("/status/500").len();
        pause(1500).await;
        assert_eq!(t.hits("/status/500").len(), calls);
    }

    config_jobs_send_their_headers_and_limit_their_attempts(
        "Jobs__0__Id" = "a", "Jobs__0__Cron" = "* * * * * *", "Jobs__0__Url" = "TARGET/status/500", "Jobs__0__Headers__X-Secret" = "s", "Jobs__0__Attempts" = "1") |t| {
        assert_eq!(t.wait_for("/status/500", 1).await[0].headers["x-secret"], "s");
        let failed = until("a failed job", async || Some(t.json("/v1/jobs/background").await).filter(|l| l["total"] != 0)).await;
        assert_eq!(failed["jobs"][0]["failedAttempts"], 1);
        assert_eq!(t.json("/v1/jobs/background?state=retrying").await["total"], 0);
        assert!(!t.get("/v1/jobs/recurring").await.2.contains("x-secret"));
    }

    a_deleted_job_never_fires() |t| {
        let id = t.enqueue("/deleted", "&delay=1").await;
        assert_eq!(t.call(Method::DELETE, &format!("/v1/jobs/background/{id}")).await.0, 200);
        pause(1500).await;
        assert!(t.hits("/deleted").is_empty());
    }

    a_kept_result_is_returned_to_its_owner_only() |t| {
        let id = t.enqueue("/csv", "&jobKey=k&owner=u1&keepResult=True").await;
        assert_eq!(t.enqueue("/csv", "&jobKey=k&owner=u1&keepResult=true").await, id);
        let (status, headers, body) = t.get("/v1/jobs/k/result?userId=u1&wait=5").await;
        assert_eq!((status.as_u16(), &*body, &headers["x-job-state"], &headers["content-type"]), (200, "a,b", &"Completed".parse().unwrap(), &"text/csv".parse().unwrap()));
        for path in ["/v1/jobs/k/result", "/v1/jobs/k/result?userId=u2", "/v1/jobs/other/result?userId=u1"] {
            assert_eq!(t.get(path).await.0, 404);
        }
        assert_eq!(t.hits("/csv").len(), 1);
    }

    concurrent_repeats_of_a_key_make_one_job() |t| {
        let ids = futures_util::future::join_all((0..20).map(|_| t.enqueue("/once", "&jobKey=k"))).await;
        assert!(ids.iter().all(|id| *id == ids[0]));
        pause(300).await;
        assert_eq!(t.hits("/once").len(), 1);
    }

    a_result_read_waits_until_the_job_is_done() |t| {
        t.enqueue("/slow/600", "&jobKey=k&keepResult=true").await;
        let (status, headers, body) = t.get("/v1/jobs/k/result").await;
        assert_eq!((status.as_u16(), &headers["retry-after"]), (202, &"1".parse().unwrap()));
        assert_eq!(serde_json::from_str::<Value>(&body).unwrap()["handle"], "k");
        let done = t.get("/v1/jobs/k/result?wait=5").await;
        assert_eq!((done.0.as_u16(), &*done.2), (200, "slow"));
        assert!((Utc::now() - t.hits("/slow/600")[0].at).num_milliseconds() < 850, "woken by the event, not the next poll");
    }

    kept_outcomes_follow_the_rules("Scheduler__MaxResultBytes" = "2000") |t| {
        let slow = "/slow/3000";
        for (key, path, options) in [("bad", "/status/400", ""), ("down", "/status/503", "&attempts=2"), ("big", "/big/2001", ""), ("fits", "/big/2000", ""), ("slow", slow, "&timeout=1&attempts=1")] {
            t.enqueue(path, &format!("&jobKey={key}&keepResult=true{options}")).await;
        }
        for (key, status, state, error) in [("bad", 400, "Completed", None), ("down", 503, "Completed", None), ("fits", 200, "Completed", None), ("big", 502, "Failed", Some("ResultTooLarge")), ("slow", 502, "Failed", Some("Timeout"))] {
            let (code, headers, body) = t.get(&format!("/v1/jobs/{key}/result?wait=8")).await;
            assert_eq!((code.as_u16(), &headers["x-job-state"]), (status, &state.parse().unwrap()), "{key}");
            if let Some(error) = error {
                assert_eq!(serde_json::from_str::<Value>(&body).unwrap(), json!({ "handle": key, "state": "Failed", "error": error }));
            }
        }
        assert_eq!((t.hits("/status/400").len(), t.hits("/status/503").len(), t.hits(slow).len()), (1, 2, 1));
    }

    an_unreachable_target_is_a_connection_error() |t| {
        let url = format!("{}/v1/jobs/http/enqueue?destinationUrl=http://127.0.0.1:1/x&jobKey=k&keepResult=true&attempts=1", t.api);
        assert_eq!(t.http.post(url).send().await.unwrap().status(), 200);
        assert!(t.get("/v1/jobs/k/result?wait=5").await.2.contains("ConnectionError"));
    }

    a_key_without_a_kept_result_reports_state() |t| {
        t.enqueue("/a", "&jobKey=k").await;
        t.wait_for("/a", 1).await;
        let (status, headers, _) = t.get("/v1/jobs/k/result?wait=5").await;
        assert_eq!((status.as_u16(), &headers["x-job-state"]), (204, &"Succeeded".parse().unwrap()));
    }

    a_full_async_queue_does_not_delay_the_default_queue("Scheduler__AsyncWorkerCount" = "1") |t| {
        t.enqueue("/slow/800", "&queue=async").await;
        t.enqueue("/second", "&queue=async").await;
        t.wait_for("/slow/800", 1).await;
        t.enqueue("/default", "").await;
        t.wait_for("/default", 1).await;
        assert!(t.hits("/second").is_empty());
        t.wait_for("/second", 1).await;
    }

    a_call_longer_than_its_lease_runs_once("Scheduler__LeaseSeconds" = "5") |t| {
        t.enqueue("/slow/6500", "").await;
        pause(7500).await;
        assert_eq!(t.hits("/slow/6500").len(), 1);
    }

    recurring_jobs_fire_can_be_triggered_and_deleted() |t| {
        let url = t.url("recurring", "/tick", "&name=n&id=1&cron=*/2%20*%20*%20*%20*%20*");
        let id = text(t.http.post(url).header("X-Demo", "1").send().await.unwrap()).await;
        assert_eq!(id, "n-1");
        assert_eq!(t.wait_for("/tick", 2).await[0].headers["x-demo"], "1");
        t.http.post(t.url("recurring", "/yearly", "&id=y&cron=0%200%201%201%20*")).send().await.unwrap();
        let list = t.json("/v1/jobs/recurring").await;
        assert_eq!(list.as_array().unwrap().iter().map(|j| j["id"].as_str().unwrap()).collect::<Vec<_>>(), ["n-1", "y"]);
        assert_eq!(t.call(Method::POST, "/v1/jobs/recurring/y/trigger").await.0, 200);
        t.wait_for("/yearly", 1).await;
        for id in ["n-1", "n-1", "nope"] {
            assert_eq!(t.call(Method::DELETE, &format!("/v1/jobs/recurring/{id}")).await.0, 200);
        }
        assert_eq!(t.call(Method::POST, "/v1/jobs/recurring/n-1/trigger").await.0, 404);
        pause(100).await;
        let ticks = t.hits("/tick").len();
        pause(2200).await;
        assert_eq!(t.hits("/tick").len(), ticks);
    }

    bad_requests_are_400() |t| {
        for query in ["&owner=u", "&keepResult=true", "&jobKey=k&resultTtl=5", "&jobKey=k&attempts=2", "&jobKey=a%20b", "&jobKey=k&keepResult=true&attempts=11", "&timeout=31", "&timeout=0", "&queue=x", "&delay=x", "&method=a%20b", "&keepResult=maybe"] {
            assert_eq!(t.http.post(t.url("enqueue", "/a", query)).send().await.unwrap().status(), 400, "{query}");
        }
        for path in ["enqueue", "enqueue?destinationUrl=ftp://x/", "enqueue?destinationUrl=/x", "schedule?destinationUrl=http://x/", "schedule?destinationUrl=http://x/&scheduledTime=soon", "recurring?destinationUrl=http://x/", "recurring?destinationUrl=http://x/&cron=nope"] {
            assert_eq!(t.call(Method::POST, &format!("/v1/jobs/http/{path}")).await.0, 400, "{path}");
        }
        assert_eq!(t.get("/health").await.0, 200);
    }

    callers_reach_only_their_own_destinations("Callers__0__Name" = "a", "Callers__0__Key" = "key-a-0123456789", "Callers__0__Destinations__0" = "TARGET/a/") |t| {
        assert_eq!(t.get("/v1/jobs/background").await.0, 401);
        assert_eq!(t.get("/c/key-b-0123456789/v1/jobs/background").await.0, 401);
        assert_eq!(t.get("/c/key-a-0123456789/v1/jobs/background").await.0, 200);
        assert_eq!(t.get("/health").await.0, 200);
        for (path, status) in [("/a/x", 200), ("/b/x", 403), ("/a/../b", 403)] {
            for (route, extra) in [("enqueue", ""), ("schedule", "&scheduledTime=2026-01-01T00:00:00Z"), ("recurring", "&cron=0%200%201%201%20*")] {
                let url = t.url(route, path, extra).replace("/v1/", "/c/key-a-0123456789/v1/");
                assert_eq!(t.http.post(url).send().await.unwrap().status(), status, "{route} {path}");
            }
        }
        let hits = t.wait_for("/a/x", 2).await;
        assert!(hits.iter().all(|h| !format!("{:?}", h.headers).contains("key-a")));
    }
}

/// Needs a store that outlives the process.
#[tokio::test]
async fn jobs_survive_a_restart_and_config_jobs_are_reconciled() {
    let Ok(redis) = std::env::var("TEST_REDIS") else { return eprintln!("TEST_REDIS is not set: skipped") };
    let cron = "*/2 * * * * *";
    let jobs = [("Jobs__0__Id", "cfg"), ("Jobs__0__Cron", cron), ("Jobs__0__Url", "TARGET/cfg"), ("Jobs__0__Method", "GET")];
    let mut t = Test::start(Some(&redis), &jobs).await;
    t.http.post(t.url("recurring", "/api", "&id=api&cron=*/2%20*%20*%20*%20*%20*")).send().await.unwrap();
    assert_eq!(t.wait_for("/cfg", 1).await[0].method, Method::GET);
    t.enqueue("/pending", "&delay=2").await;

    t.restart(&[("Jobs__0__Id", ""), ("Jobs__0__Cron", ""), ("Jobs__0__Url", ""), ("Jobs__0__Method", "")]).await;
    let ids: Vec<Value> = t.json("/v1/jobs/recurring").await.as_array().unwrap().iter().map(|j| j["id"].clone()).collect();
    assert_eq!(ids, ["api"]);
    let api_calls = t.hits("/api").len();
    t.wait_for("/pending", 1).await;
    t.wait_for("/api", api_calls + 1).await;
}

/// Two services on one store share the work, and each job and slot runs once.
#[tokio::test]
async fn replicas_run_each_job_once() {
    let Ok(redis) = std::env::var("TEST_REDIS") else { return eprintln!("TEST_REDIS is not set: skipped") };
    let t = Test::start(Some(&redis), &[]).await;
    let _second = run(&t.settings).await;
    t.http.post(t.url("recurring", "/tick", "&id=t&cron=*%20*%20*%20*%20*%20*")).send().await.unwrap();
    futures_util::future::join_all((0..200).map(|i| t.enqueue(["/x/0", "/x/1", "/x/2", "/x/3"][i % 4], "&delay=1"))).await;
    pause(3500).await;
    assert_eq!((0..4).map(|i| t.hits(&format!("/x/{i}")).len()).sum::<usize>(), 200);
    let mut slots: Vec<i64> = t.hits("/tick").iter().map(|h| h.at.timestamp()).collect();
    let fired = slots.len();
    slots.dedup();
    assert!(fired >= 3 && slots.len() == fired, "{slots:?} of {fired}");
}
