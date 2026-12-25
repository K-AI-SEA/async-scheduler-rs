//! Logs, traces and metrics. Traces and metrics go to an OTLP collector named by the standard `OTEL_*` variables, from
//! threads of their own: a call only adds to memory, and a slow or absent collector loses telemetry, not calls.
use std::{
    sync::{Arc, Weak},
    time::Duration,
};

use anyhow::Result;
use opentelemetry::{
    KeyValue, global,
    metrics::{Counter, Histogram, Meter},
    trace::TracerProvider,
};
use opentelemetry_http::{HeaderExtractor, HeaderInjector};
use opentelemetry_sdk::{
    Resource,
    metrics::SdkMeterProvider,
    propagation::TraceContextPropagator,
    resource::{EnvResourceDetector, SdkProvidedResourceDetector, TelemetryResourceDetector},
    trace::SdkTracerProvider,
};
use reqwest::header::HeaderMap;
use tokio::runtime::Handle;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::{EnvFilter, Layer, filter::LevelFilter, layer::SubscriberExt, util::SubscriberInitExt};

use crate::store::*;

const NAME: &str = "async-scheduler";
/// Seconds. Callbacks are a few milliseconds late at most, and may take minutes.
const BUCKETS: [f64; 15] = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0];

pub struct Telemetry {
    traces: Option<SdkTracerProvider>,
    metrics: Option<SdkMeterProvider>,
}

impl Telemetry {
    /// Call it once, before the service starts.
    pub fn start() -> Result<Self> {
        // Replicas need an id each, or their counters overwrite one another. Whatever OTEL_* sets comes first.
        let resource = Resource::builder_empty()
            .with_attribute(KeyValue::new("service.instance.id", uuid::Uuid::new_v4().to_string()))
            .with_detectors(&[Box::new(TelemetryResourceDetector), Box::new(EnvResourceDetector::new()), Box::new(SdkProvidedResourceDetector)])
            .build();
        let mut telemetry = Self { traces: None, metrics: None };
        if exported("TRACES") {
            global::set_text_map_propagator(TraceContextPropagator::new());
            let exporter = opentelemetry_otlp::SpanExporter::builder().with_tonic().build()?;
            telemetry.traces = Some(SdkTracerProvider::builder().with_resource(resource.clone()).with_batch_exporter(exporter).build());
        }
        if exported("METRICS") {
            let exporter = opentelemetry_otlp::MetricExporter::builder().with_tonic().build()?;
            let metrics = SdkMeterProvider::builder().with_resource(resource).with_periodic_exporter(exporter).build();
            global::set_meter_provider(metrics.clone());
            telemetry.metrics = Some(metrics);
        }
        let logs = tracing_subscriber::fmt::layer().with_ansi(false).with_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")));
        let spans = telemetry.traces.as_ref().map(|t| {
            let layer = tracing_opentelemetry::layer().with_tracer(t.tracer(NAME));
            layer.with_location(false).with_threads(false).with_target(false).with_tracked_inactivity(false).with_filter(LevelFilter::INFO)
        });
        tracing_subscriber::registry().with(logs).with(spans).init();
        Ok(telemetry)
    }

    /// Sends what is left. Both at once, as each may wait 5 s for an absent collector.
    pub fn stop(self) {
        std::thread::scope(|s| {
            s.spawn(|| self.traces.map(|t| t.shutdown()));
            s.spawn(|| self.metrics.map(|m| m.shutdown()));
        });
    }
}

/// Whether a signal has an endpoint and is not switched off. The SDK reads the other variables itself.
fn exported(signal: &str) -> bool {
    let set = |name: &str| std::env::var(name).is_ok_and(|v| !v.is_empty());
    let off = std::env::var(format!("OTEL_{signal}_EXPORTER")).is_ok_and(|v| v == "none");
    !off && (set("OTEL_EXPORTER_OTLP_ENDPOINT") || set(&format!("OTEL_EXPORTER_OTLP_{signal}_ENDPOINT")))
}

/// Puts a new span in the trace that `headers` name, and makes them name the span. A span that has been entered has
/// started, and can no longer move. Without tracing the headers stay as they are.
pub fn continue_trace(span: &Span, headers: &mut HeaderMap) {
    global::get_text_map_propagator(|propagator| {
        let _ = span.set_parent(propagator.extract(&HeaderExtractor(headers)));
        propagator.inject_context(&span.context(), &mut HeaderInjector(headers));
    });
}

/// Attributes are few and fixed: never a URL, a job id or a caller. Without a meter provider all of this does nothing.
pub struct Metrics {
    detailed: bool,
    callbacks: Counter<u64>,
    duration: Histogram<f64>,
    lateness: Histogram<f64>,
}

impl Metrics {
    pub fn new(store: &Arc<dyn Store>, detailed: bool) -> Self {
        let meter = global::meter(NAME);
        gauge(&meter, store, "scheduler.queue.backlog", "Jobs that are due and not started", |c| {
            vec![(c.due_default, Some(DEFAULT_QUEUE)), (c.due_async, Some(ASYNC_QUEUE))]
        });
        gauge(&meter, store, "scheduler.jobs.failed", "Failed jobs that are kept, as the jobs API lists them", |c| vec![(c.failed, None)]);
        if detailed {
            gauge(&meter, store, "scheduler.jobs.retrying", "Jobs that failed and will be tried again", |c| vec![(c.retrying, None)]);
        }
        Self {
            detailed,
            callbacks: meter.u64_counter("scheduler.callbacks").with_description("Callbacks made, by outcome").build(),
            duration: seconds(&meter, "scheduler.callback.duration", "Time a callback took"),
            lateness: seconds(&meter, "scheduler.callback.lateness", "Start of a callback minus the time it was due"),
        }
    }

    pub fn callback(&self, queue: &'static str, outcome: &'static str, late: Duration, took: Duration, answer: &Outcome) {
        let queue = KeyValue::new("queue", queue);
        self.lateness.record(late.as_secs_f64(), std::slice::from_ref(&queue));
        let mut attributes = vec![queue, KeyValue::new("outcome", outcome)];
        if self.detailed {
            match answer.error {
                Some(error) => attributes.push(KeyValue::new("error.type", error)),
                None => attributes.push(KeyValue::new("http.response.status_code", i64::from(answer.status))),
            }
        }
        self.callbacks.add(1, &attributes);
        self.duration.record(took.as_secs_f64(), &attributes);
    }
}

/// How long each store operation takes: one of the detailed metrics.
pub fn store_duration() -> Histogram<f64> {
    seconds(&global::meter(NAME), "scheduler.store.duration", "Time a Redis operation took")
}

fn seconds(meter: &Meter, name: &'static str, description: &'static str) -> Histogram<f64> {
    meter.f64_histogram(name).with_unit("s").with_description(description).with_boundaries(BUCKETS.to_vec()).build()
}

/// A number of jobs, and the queue they are in.
type Reading = (u64, Option<&'static str>);

/// A number read from the store at each export, on the exporter's thread. Every replica reports the same one.
fn gauge(meter: &Meter, store: &Arc<dyn Store>, name: &'static str, description: &'static str, read: fn(Counts) -> Vec<Reading>) {
    let (store, runtime): (Weak<dyn Store>, _) = (Arc::downgrade(store), Handle::current());
    let observe = move |observer: &dyn opentelemetry::metrics::AsyncInstrument<u64>| {
        let Some(store) = store.upgrade() else { return };
        let counts = runtime.block_on(async { tokio::time::timeout(Duration::from_secs(2), store.counts()).await });
        if let Ok(Ok(counts)) = counts {
            for (value, queue) in read(counts) {
                observer.observe(value, queue.map(|q| KeyValue::new("queue", q)).as_slice());
            }
        }
    };
    meter.u64_observable_gauge(name).with_description(description).with_callback(observe).build();
}
