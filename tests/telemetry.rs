//! What the service traces and measures, seen by in-memory exporters.
mod common;

use std::{sync::LazyLock, time::Duration};

use axum::http::Method;
use common::*;
use opentelemetry::{
    global,
    trace::{SpanKind, TracerProvider},
};
use opentelemetry_sdk::{
    metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    },
    propagation::TraceContextPropagator,
    trace::{InMemorySpanExporter, SdkTracerProvider, SpanData},
};
use tokio::sync::Mutex;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

struct Collector {
    spans: InMemorySpanExporter,
    metrics: InMemoryMetricExporter,
    meters: SdkMeterProvider,
}

/// Telemetry is global to the process, so the tests that count things take turns.
static COLLECTOR: LazyLock<Mutex<Collector>> = LazyLock::new(|| {
    let (spans, metrics) = (InMemorySpanExporter::default(), InMemoryMetricExporter::default());
    let traces = SdkTracerProvider::builder().with_simple_exporter(spans.clone()).build();
    let meters = SdkMeterProvider::builder().with_periodic_exporter(metrics.clone()).build();
    global::set_text_map_propagator(TraceContextPropagator::new());
    global::set_meter_provider(meters.clone());
    tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(traces.tracer("test"))).init();
    Mutex::new(Collector { spans, metrics, meters })
});

impl Collector {
    fn trace(&self, id: &str) -> Vec<SpanData> {
        self.spans.get_finished_spans().unwrap().into_iter().filter(|s| s.span_context.trace_id().to_string() == id).collect()
    }

    /// Every data point as `name{attributes}` and its value, or its count for a histogram.
    fn points(&self) -> Vec<(String, u64)> {
        self.metrics.reset();
        self.meters.force_flush().unwrap();
        let mut points = Vec::new();
        for metric in self.metrics.get_finished_metrics().unwrap().iter().flat_map(|r| r.scope_metrics()).flat_map(|s| s.metrics()) {
            let mut add = |attributes: &mut dyn Iterator<Item = &opentelemetry::KeyValue>, value| {
                let mut attributes: Vec<_> = attributes.map(|a| format!("{}={}", a.key, a.value)).collect();
                attributes.sort();
                points.push((format!("{}{{{}}}", metric.name(), attributes.join(",")), value));
            };
            match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => sum.data_points().for_each(|p| add(&mut p.attributes(), p.value())),
                AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge.data_points().for_each(|p| add(&mut p.attributes(), p.value())),
                AggregatedMetrics::F64(MetricData::Histogram(h)) => h.data_points().for_each(|p| add(&mut p.attributes(), p.count())),
                other => panic!("{}: {other:?}", metric.name()),
            }
        }
        points
    }
}

/// In memory and, when `TEST_REDIS` names one, on Redis.
fn stores() -> Vec<Option<String>> {
    [None].into_iter().chain(std::env::var("TEST_REDIS").ok().map(Some)).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn callbacks_join_their_callers_trace() {
    let collector = COLLECTOR.lock().await;
    for (i, redis) in stores().iter().enumerate() {
        let t = Test::start(redis.as_deref(), &[]).await;
        let trace = format!("0af7651916cd43dd8448eb211c8031{i:02}");
        let add = async |path: &str, trace: &str, flags: &str| {
            let request = t.http.post(t.url("enqueue", path, "")).header("traceparent", format!("00-{trace}-b7ad6b7169203331-{flags}"));
            assert_eq!(request.send().await.unwrap().status(), 200);
        };
        // The caller's request, then the request that added the job, then each attempt, then the target.
        add("/flaky", &trace, "01").await;
        let hits = t.wait_for("/flaky", 2).await;
        let spans = until("three spans", async || Some(collector.trace(&trace)).filter(|s| s.len() == 3)).await;
        let added = spans.iter().find(|s| s.span_kind == SpanKind::Server).unwrap();
        assert_eq!((&*added.name, &*added.parent_span_id.to_string()), ("POST /v1/jobs/http/enqueue", "b7ad6b7169203331"));
        let attempts: Vec<_> = spans.iter().filter(|s| s.span_kind == SpanKind::Client).collect();
        assert!(attempts.iter().all(|s| s.parent_span_id == added.span_context.span_id()));
        for (hit, attempt) in hits.iter().zip(attempts) {
            assert_eq!(hit.headers["traceparent"], *format!("00-{trace}-{}-01", attempt.span_context.span_id()));
        }

        // A caller that is not sampled stays that way, here and at the target.
        let unsampled = format!("1af7651916cd43dd8448eb211c8031{i:02}");
        add("/a", &unsampled, "00").await;
        let sent = t.wait_for("/a", 1).await[0].headers["traceparent"].to_str().unwrap().to_owned();
        assert!(sent.starts_with(&format!("00-{unsampled}-")) && sent.ends_with("-00"), "{sent}");
        t.enqueue("/b", "").await; // no caller's trace: one of its own
        t.wait_for("/b", 1).await;
        assert!(collector.trace(&unsampled).is_empty());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_count_callbacks_and_waiting_jobs() {
    let collector = COLLECTOR.lock().await;
    for (redis, detailed) in stores().iter().flat_map(|r| [(r, "false"), (r, "true")]) {
        let before = collector.points();
        let once = [("Jobs__0__Id", "once"), ("Jobs__0__Cron", "0 0 1 1 *"), ("Jobs__0__Url", "TARGET/status/500"), ("Jobs__0__Attempts", "1")];
        let settings = [&once[..], &[("Scheduler__DetailedMetrics", detailed), ("Scheduler__AsyncWorkerCount", "1")]].concat();
        let t = Test::start(redis.as_deref(), &settings).await;
        t.enqueue("/a", "").await;
        t.enqueue("/status/500", "").await;
        assert_eq!(t.call(Method::POST, "/v1/jobs/recurring/once/trigger").await.0, 200); // its only attempt
        t.enqueue("/later", "&delay=600").await;
        t.enqueue("/slow/1500", "&queue=async").await;
        t.wait_for("/slow/1500", 1).await;
        t.enqueue("/waiting", "&queue=async").await;
        t.wait_for("/status/500", 2).await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let points = collector.points();
        let new = |name: &str| {
            let value = |points: &[(String, u64)]| points.iter().find(|(n, _)| n == name).map_or(0, |(_, v)| *v);
            value(&points) - if name.starts_with("scheduler.callback") { value(&before) } else { 0 }
        };
        let status = |code| if detailed == "true" { format!("http.response.status_code={code},") } else { String::new() };
        for (outcome, code) in [("succeeded", 200), ("retrying", 500), ("failed", 500)] {
            for name in ["scheduler.callbacks", "scheduler.callback.duration"] {
                assert_eq!(new(&format!("{name}{{{}outcome={outcome},queue=default}}", status(code))), 1, "{name} {outcome} {points:?}");
            }
        }
        assert_eq!(new("scheduler.callback.lateness{queue=default}"), 3);
        assert_eq!((new("scheduler.queue.backlog{queue=default}"), new("scheduler.queue.backlog{queue=async}")), (0, 1), "{points:?}");
        assert_eq!(new("scheduler.jobs.failed{}"), 1);
        assert_eq!(new("scheduler.jobs.retrying{}"), u64::from(detailed == "true"));
        assert_eq!(points.iter().any(|(n, _)| n == "scheduler.store.duration{operation=claim}"), detailed == "true" && redis.is_some());
        t.service.stop.cancel();
        t.service.done.await.unwrap();
    }
}
