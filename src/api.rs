//! The HTTP API: the .NET service's `/v1` routes, and the jobs API that replaces its dashboard.
use std::{collections::HashMap, convert::Infallible, sync::Arc, time::Duration};

use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequestParts, Path, Request, State},
    http::{HeaderMap, StatusCode, Uri, header, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use chrono::{DateTime, NaiveDateTime, Utc};
use serde_json::json;
use tokio::sync::broadcast::error::RecvError;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, error, field, info_span};
use url::Url;

use crate::{
    config::{Caller, Config, http_url, is_method},
    cron,
    store::*,
    telemetry::continue_trace,
};

const MAX_BODY_BYTES: usize = 30_000_000;
const DEFAULT_RESULT_TTL: u64 = 3600;
const OPENAPI: &str = include_str!("openapi.json");
const JOB_STATE: &str = "x-job-state";

#[derive(Clone)]
pub struct App {
    pub store: Arc<dyn Store>,
    pub config: Arc<Config>,
    pub stop: CancellationToken,
}

pub fn router(app: App) -> Router {
    let routes = Router::new()
        .route("/health", get(health))
        .route("/swagger/v1/swagger.json", get(([(header::CONTENT_TYPE, "application/json")], OPENAPI)))
        .route("/v1/jobs/http/enqueue", post(enqueue).layer(middleware::from_fn(traced)))
        .route("/v1/jobs/http/schedule", post(schedule).layer(middleware::from_fn(traced)))
        .route("/v1/jobs/http/recurring", post(add_recurring))
        .route("/v1/jobs/{job_key}/result", get(result))
        .route("/v1/jobs/background", get(list_jobs))
        .route("/v1/jobs/background/{id}", get(get_job).merge(delete(delete_job)))
        .route("/v1/jobs/background/{id}/retry", post(retry_job))
        .route("/v1/jobs/recurring", get(list_recurring))
        .route("/v1/jobs/recurring/{id}", delete(delete_recurring))
        .route("/v1/jobs/recurring/{id}/trigger", post(trigger_recurring))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(app.clone());
    // Outside the router, so routes match the path with /c/{key} removed.
    Router::new().fallback_service(routes).layer(middleware::from_fn_with_state(app, caller_gate))
}

/// Adding a job is a span in its caller's trace, and the job keeps the request's headers, so its callbacks join it there.
async fn traced(mut request: Request, next: Next) -> Response {
    let (method, path) = (request.method(), request.uri().path());
    let span = info_span!("add", otel.name = %format!("{method} {path}"), otel.kind = "server", http.request.method = %method, http.route = %path,
        http.response.status_code = field::Empty, otel.status_code = field::Empty);
    continue_trace(&span, request.headers_mut());
    let response = next.run(request).instrument(span.clone()).await;
    span.record("http.response.status_code", response.status().as_u16());
    if response.status().is_server_error() {
        span.record("otel.status_code", "ERROR");
    }
    response
}

pub enum ApiError {
    Bad(String),
    Response(Box<Response>),
    Store(anyhow::Error),
}

impl<E: Into<anyhow::Error>> From<E> for ApiError {
    fn from(error: E) -> Self {
        Self::Store(error.into())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Bad(message) => (StatusCode::BAD_REQUEST, Json(message)).into_response(),
            Self::Response(response) => *response,
            Self::Store(error) => {
                error!("Job store: {error:#}");
                (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "error": "The job store is unavailable." }))).into_response()
            }
        }
    }
}

type ApiResult<T = Response> = Result<T, ApiError>;

fn bad<T>(message: impl Into<String>) -> ApiResult<T> {
    Err(ApiError::Bad(message.into()))
}

/// Query parameters by lower-cased name, as the .NET service matched them.
struct Query(HashMap<String, String>);

impl<S: Sync> FromRequestParts<S> for Query {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Infallible> {
        let query = parts.uri.query().unwrap_or_default();
        Ok(Self(form_urlencoded::parse(query.as_bytes()).map(|(k, v)| (k.to_lowercase(), v.into_owned())).collect()))
    }
}

impl Query {
    fn get(&self, name: &str) -> Option<&str> {
        self.0.get(&name.to_lowercase()).map(String::as_str).filter(|v| !v.is_empty())
    }

    fn required(&self, name: &str) -> ApiResult<&str> {
        self.get(name).map_or_else(|| bad(format!("{name} is required.")), Ok)
    }

    fn number(&self, name: &str) -> ApiResult<Option<i64>> {
        let parse = |v: &str| v.parse().map_or_else(|_| bad(format!("{name} must be a whole number.")), Ok);
        self.get(name).map(parse).transpose()
    }

    fn flag(&self, name: &str) -> ApiResult<bool> {
        match self.get(name).map(str::to_lowercase).as_deref() {
            None | Some("false") => Ok(false),
            Some("true") => Ok(true),
            _ => bad(format!("{name} must be true or false.")),
        }
    }

    /// The call this request asks for, once its destination is known to be valid and allowed.
    fn call(&self, headers: &HeaderMap, body: Bytes, caller: &CallerExt) -> ApiResult<Call> {
        let destination = self.required("destinationUrl")?;
        // Some callers escape the URL twice; the .NET service always unescaped twice.
        let unescaped = percent_encoding::percent_decode_str(destination).decode_utf8_lossy();
        let Some(url) = http_url(destination).or_else(|| http_url(&unescaped)) else {
            return bad("destinationUrl must be an absolute http(s) URL.");
        };
        check_destination(caller, &url)?;
        let method = self.get("method").unwrap_or("POST").to_uppercase();
        if !is_method(&method) {
            return bad("method is not a valid HTTP method.");
        }
        let headers = headers.iter().map(|(k, v)| (k.to_string(), String::from_utf8_lossy(v.as_bytes()).into_owned())).collect();
        Ok(Call { url: url.into(), method, headers, body: body.into(), ..Default::default() })
    }
}

async fn health(State(app): State<App>) -> Response {
    match tokio::time::timeout(Duration::from_secs(2), app.store.ping()).await {
        Ok(Ok(())) => "Healthy".into_response(),
        _ => (StatusCode::SERVICE_UNAVAILABLE, "Unhealthy").into_response(),
    }
}

async fn enqueue(State(app): State<App>, query: Query, caller: CallerExt, headers: HeaderMap, body: Bytes) -> ApiResult<Json<String>> {
    let mut call = query.call(&headers, body, &caller)?;
    let delay = Duration::from_secs(query.number("delay")?.unwrap_or(0).max(0) as u64);
    let queue = keyed_options(&app.config, &query, &mut call)?;
    Ok(Json(app.store.add(queue, When::In(delay), &call).await?))
}

/// The optional `enqueue` parameters. Returns the queue.
fn keyed_options(config: &Config, query: &Query, call: &mut Call) -> ApiResult<&'static str> {
    let (key, owner, keep) = (query.get("jobKey"), query.get("owner"), query.flag("keepResult")?);
    let (ttl, attempts, timeout) = (query.number("resultTtl")?, query.number("attempts")?, query.number("timeout")?);
    let max_timeout = config.callback_timeout.as_secs() as i64;
    match () {
        _ if key.is_some_and(|k| !is_job_key(k)) => return bad("jobKey must be 1-128 characters of A-Z a-z 0-9 . _ ~ -."),
        _ if owner.is_some() && key.is_none() => return bad("owner needs a jobKey."),
        _ if keep && key.is_none() => return bad("keepResult needs a jobKey."),
        _ if ttl.is_some() && !keep => return bad("resultTtl needs keepResult=true."),
        _ if ttl.is_some_and(|t| !(1..=86400).contains(&t)) => return bad("resultTtl must be 1-86400 seconds."),
        _ if attempts.is_some() && !keep => return bad("attempts needs keepResult=true."),
        _ if attempts.is_some_and(|a| !(1..=10).contains(&a)) => return bad("attempts must be 1-10."),
        _ if timeout.is_some_and(|t| !(1..=max_timeout).contains(&t)) => {
            return bad(format!("timeout must be 1-{max_timeout} seconds (CallbackTimeoutSeconds)."));
        }
        _ => {}
    }
    call.job_key = key.map(Into::into);
    call.owner = owner.unwrap_or_default().into();
    call.result_ttl = keep.then(|| ttl.map_or(DEFAULT_RESULT_TTL, |t| t as u64));
    call.attempts = attempts.map(|a| a as u32);
    call.timeout = timeout.map(|t| t as u64);
    match query.get("queue") {
        None | Some(DEFAULT_QUEUE) => Ok(DEFAULT_QUEUE),
        Some(ASYNC_QUEUE) => Ok(ASYNC_QUEUE),
        _ => bad("queue must be 'default' or 'async'."),
    }
}

fn is_job_key(key: &str) -> bool {
    (1..=128).contains(&key.len()) && key.bytes().all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
}

async fn schedule(State(app): State<App>, query: Query, caller: CallerExt, headers: HeaderMap, body: Bytes) -> ApiResult<Json<String>> {
    let call = query.call(&headers, body, &caller)?;
    let Some(time) = parse_time(query.required("scheduledTime")?) else {
        return bad("scheduledTime must be an ISO 8601 time.");
    };
    // Up to the next whole millisecond, so a job is never early.
    let ms = time.timestamp_millis() + i64::from(time.timestamp_subsec_nanos() % 1_000_000 > 0);
    Ok(Json(app.store.add(DEFAULT_QUEUE, When::At(ms), &call).await?))
}

/// ISO 8601; UTC when it names no offset.
fn parse_time(s: &str) -> Option<DateTime<Utc>> {
    if let Ok(time) = DateTime::parse_from_rfc3339(s) {
        return Some(time.into());
    }
    let naive = |format| NaiveDateTime::parse_from_str(s, format).ok();
    naive("%Y-%m-%dT%H:%M:%S%.f").or_else(|| naive("%Y-%m-%dT%H:%M")).map(|t| t.and_utc())
}

async fn add_recurring(State(app): State<App>, query: Query, caller: CallerExt, headers: HeaderMap, body: Bytes) -> ApiResult<Json<String>> {
    let mut call = query.call(&headers, body, &caller)?;
    // Each firing is its own trace, not part of the one that registered it.
    call.headers.retain(|(name, _)| name != "traceparent" && name != "tracestate");
    let cron = query.required("cron")?;
    let next = cron::next(cron, Utc::now().timestamp_millis()).or_else(|e| bad(format!("cron is not valid: {e}")))?;
    let id = query.get("id").map_or_else(|| uuid::Uuid::new_v4().to_string(), Into::into);
    let id = query.get("name").map(|name| format!("{name}-{id}")).unwrap_or(id);
    app.store.cron_set(&id, &Recurring { cron: cron.into(), call }, next).await?;
    Ok(Json(id))
}

async fn result(State(app): State<App>, Path(key): Path<String>, query: Query) -> ApiResult {
    if !is_job_key(&key) {
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    let wait = Duration::from_secs(query.number("wait")?.unwrap_or(0).max(0) as u64).min(app.config.max_wait);
    let deadline = Instant::now() + wait;
    let mut events = app.store.events(); // before the first read, so no change is missed
    loop {
        let record = app.store.by_key(&key).await?;
        // Unknown and someone else's look the same, so neither existence nor ownership leaks.
        let Some(record) = record.filter(|r| r.owner == query.get("userId").unwrap_or_default()) else {
            return Ok(StatusCode::NOT_FOUND.into_response());
        };
        if let Some(outcome) = record.outcome {
            return Ok(outcome_response(&key, outcome));
        }
        let state = |status, body| (status, [(JOB_STATE, record.state.clone().unwrap_or_default())], body).into_response();
        match record.state.as_deref() {
            None | Some("Deleted") => return Ok(StatusCode::NOT_FOUND.into_response()),
            Some("Succeeded") => return Ok(state(StatusCode::NO_CONTENT, ().into_response())),
            Some("Failed") => {
                return Ok(state(StatusCode::BAD_GATEWAY, Json(json!({ "handle": key, "state": "Failed", "error": "JobFailed" })).into_response()));
            }
            Some(s) if Instant::now() >= deadline || app.stop.is_cancelled() => {
                let mut response = state(StatusCode::ACCEPTED, Json(json!({ "handle": key, "state": s })).into_response());
                response.headers_mut().insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
                return Ok(response);
            }
            _ => {}
        }
        let done = format!("done:{}", record.id);
        let finished = async {
            loop {
                match events.recv().await {
                    Ok(event) if *event == *done => return,
                    Err(RecvError::Lagged(_)) => return,
                    Err(RecvError::Closed) => std::future::pending().await,
                    Ok(_) => {}
                }
            }
        };
        tokio::select! {
            _ = finished => {}
            _ = tokio::time::sleep_until(deadline.min(Instant::now() + Duration::from_secs(1))) => {}
            _ = app.stop.cancelled() => {}
        }
    }
}

/// The target's answer, verbatim, or a 502 when there was none. `X-Job-State` tells the two apart.
fn outcome_response(key: &str, outcome: Outcome) -> Response {
    if let Some(error) = outcome.error {
        return (StatusCode::BAD_GATEWAY, [(JOB_STATE, "Failed")], Json(json!({ "handle": key, "state": "Failed", "error": error }))).into_response();
    }
    let status = StatusCode::from_u16(outcome.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut response = (status, [(JOB_STATE, "Completed")], outcome.body).into_response();
    match outcome.content_type.and_then(|t| t.parse().ok()) {
        Some(content_type) => response.headers_mut().insert(header::CONTENT_TYPE, content_type),
        None => response.headers_mut().remove(header::CONTENT_TYPE),
    };
    response
}

async fn list_jobs(State(app): State<App>, query: Query) -> ApiResult {
    let which = match query.get("state").unwrap_or("failed").to_lowercase().as_str() {
        "failed" => Listing::Failed,
        "retrying" => Listing::Retrying,
        "pending" => Listing::Pending,
        "succeeded" => Listing::Succeeded,
        _ => return bad("state must be 'failed', 'retrying', 'pending' or 'succeeded'."),
    };
    let offset = query.number("offset")?.unwrap_or(0).max(0) as usize;
    let limit = query.number("limit")?.unwrap_or(50).clamp(1, 200) as usize;
    let (total, jobs) = app.store.list(which, offset, limit).await?;
    let c = app.store.counts().await?;
    let counts = json!({ "failed": c.failed, "retrying": c.retrying, "pending": c.pending, "succeeded": c.succeeded });
    Ok(Json(json!({ "total": total, "jobs": jobs, "counts": counts })).into_response())
}

async fn get_job(State(app): State<App>, Path(id): Path<String>) -> ApiResult {
    Ok(app.store.get(&id).await?.map_or_else(|| StatusCode::NOT_FOUND.into_response(), |job| Json(job).into_response()))
}

async fn delete_job(State(app): State<App>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    Ok(if app.store.delete(&id).await? { StatusCode::OK } else { StatusCode::NOT_FOUND })
}

async fn retry_job(State(app): State<App>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    Ok(match app.store.retry(&id).await? {
        Some(true) => StatusCode::OK,
        Some(false) => StatusCode::CONFLICT,
        None => StatusCode::NOT_FOUND,
    })
}

async fn list_recurring(State(app): State<App>) -> ApiResult {
    let jobs = app.store.cron_list().await?;
    let jobs =
        jobs.into_iter().map(|(id, next, r)| json!({ "id": id, "cron": r.cron, "url": r.call.url, "method": r.call.method, "nextRunAt": iso_time(next) }));
    Ok(Json(jobs.collect::<Vec<_>>()).into_response())
}

async fn delete_recurring(State(app): State<App>, Path(id): Path<String>) -> ApiResult<StatusCode> {
    app.store.cron_delete(&id).await?;
    Ok(StatusCode::OK)
}

async fn trigger_recurring(State(app): State<App>, Path(id): Path<String>) -> ApiResult {
    match app.store.cron_list().await?.into_iter().find(|(i, ..)| *i == id) {
        Some((_, _, recurring)) => Ok(Json(app.store.add(DEFAULT_QUEUE, When::In(Duration::ZERO), &recurring.call).await?).into_response()),
        None => Ok(StatusCode::NOT_FOUND.into_response()),
    }
}

/// The caller resolved from `/c/{key}`; `None` when no `Callers` are configured.
type CallerExt = Option<Extension<Arc<(usize, Arc<Config>)>>>;

/// With `Callers` configured, `/v1` is only reachable as `/c/{key}/v1/...`. The key is in the path, never a header, so
/// it is not forwarded to destinations.
async fn caller_gate(State(app): State<App>, mut request: Request, next: Next) -> Response {
    let refuse = |error: &str| (StatusCode::UNAUTHORIZED, Json(json!({ "error": error }))).into_response();
    let path = request.uri().path();
    if let Some(rest) = path.strip_prefix("/c/") {
        let (key, rest) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let key = percent_encoding::percent_decode_str(key).collect::<Vec<u8>>();
        let Some(caller) = app.config.callers.iter().position(|c| same(c.key.as_bytes(), &key)) else {
            return refuse("Unknown caller key.");
        };
        let query = request.uri().query().map(|q| format!("?{q}")).unwrap_or_default();
        let Ok(uri) = format!("{}{query}", if rest.is_empty() { "/" } else { rest }).parse::<Uri>() else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        *request.uri_mut() = uri;
        request.extensions_mut().insert(Arc::new((caller, app.config.clone())));
    } else if !app.config.callers.is_empty() && path != "/health" {
        return refuse("Callers are configured: call the API as /c/{key}/v1/... with the key configured for your service.");
    }
    next.run(request).await
}

fn check_destination(caller: &CallerExt, url: &Url) -> ApiResult<()> {
    let Some(Extension(found)) = caller else { return Ok(()) };
    let caller: &Caller = &found.1.callers[found.0];
    if caller.allows(url) {
        return Ok(());
    }
    let body = json!({ "error": format!("destinationUrl '{url}' is not allowed for caller '{}'.", caller.name),
        "allowed": caller.destinations.iter().map(Url::as_str).collect::<Vec<_>>() });
    Err(ApiError::Response(Box::new((StatusCode::FORBIDDEN, Json(body)).into_response())))
}

/// Compares without stopping at the first difference.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |diff, (x, y)| diff | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    #[test]
    fn times_without_an_offset_are_utc() {
        for s in ["2026-12-01T09:00:00Z", "2026-12-01T19:00:00+10:00", "2026-12-01T09:00:00", "2026-12-01T09:00:00.000", "2026-12-01T09:00"] {
            assert_eq!(super::parse_time(s).unwrap().timestamp(), 1_796_115_600, "{s}");
        }
        assert!(super::parse_time("tomorrow").is_none());
    }
}
