//! A running service and a receiver for its callbacks, shared by the tests.
#![allow(dead_code)] // each test binary uses its own part
use std::{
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
use serde_json::Value;

#[derive(Clone)]
pub struct Hit {
    pub at: DateTime<Utc>,
    pub method: Method,
    pub path: String,
    pub headers: HeaderMap,
    pub body: Bytes,
}

pub type Hits = Arc<Mutex<Vec<Hit>>>;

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

pub struct Test {
    pub service: Service,
    pub api: String,
    pub target: String,
    pub hits: Hits,
    pub http: Client,
    pub settings: Vec<(String, String)>,
}

impl Test {
    pub async fn start(redis: Option<&str>, extra: &[(&str, &str)]) -> Self {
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
    pub async fn restart(&mut self, changes: &[(&str, &str)]) {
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

    pub async fn call(&self, method: Method, path: &str) -> (StatusCode, HeaderMap, String) {
        let response = self.http.request(method, format!("{}{path}", self.api)).send().await.unwrap();
        (response.status(), response.headers().clone(), response.text().await.unwrap())
    }

    pub async fn get(&self, path: &str) -> (StatusCode, HeaderMap, String) {
        self.call(Method::GET, path).await
    }

    pub async fn json(&self, path: &str) -> Value {
        serde_json::from_str(&self.get(path).await.2).unwrap()
    }

    pub fn url(&self, route: &str, path: &str, query: &str) -> String {
        let destination: String = form_urlencoded::byte_serialize(format!("{}{path}", self.target).as_bytes()).collect();
        format!("{}/v1/jobs/http/{route}?destinationUrl={destination}{query}", self.api)
    }

    pub async fn enqueue(&self, path: &str, query: &str) -> String {
        let response = self.http.post(self.url("enqueue", path, query)).body("{}").send().await.unwrap();
        assert_eq!(response.status(), 200);
        text(response).await
    }

    pub fn hits(&self, path: &str) -> Vec<Hit> {
        self.hits.lock().unwrap().iter().filter(|h| h.path == path).cloned().collect()
    }

    pub async fn wait_for(&self, path: &str, count: usize) -> Vec<Hit> {
        until(&format!("{count} x {path}"), async || Some(self.hits(path)).filter(|h| h.len() >= count)).await
    }

    pub async fn wait_for_state(&self, id: &str, state: &str) -> Value {
        until(state, async || Some(self.json(&format!("/v1/jobs/background/{id}")).await).filter(|j| j["state"] == state)).await
    }
}

pub async fn run(settings: &[(String, String)]) -> Service {
    let mut all = Settings::default();
    settings.iter().for_each(|(k, v)| all.set(k, v.as_str()));
    async_scheduler::start(Config::parse(&all).unwrap()).await.unwrap()
}

pub async fn until<T>(what: &str, mut check: impl AsyncFnMut() -> Option<T>) -> T {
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
pub async fn text(response: reqwest::Response) -> String {
    serde_json::from_slice(&response.bytes().await.unwrap()).unwrap()
}

pub async fn pause(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}
