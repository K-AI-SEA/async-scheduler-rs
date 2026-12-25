use std::{
    io::{Read, Write},
    net::TcpStream,
    process::ExitCode,
    time::Duration,
};

use anyhow::Result;
use async_scheduler::config::{Config, Settings};
use opentelemetry::{global, trace::TracerProvider};
use opentelemetry_sdk::{propagation::TraceContextPropagator, trace::SdkTracerProvider};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::{EnvFilter, Layer, filter::LevelFilter, layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() -> ExitCode {
    if std::env::args().any(|a| a == "--healthcheck") {
        return if healthy().unwrap_or(false) { ExitCode::SUCCESS } else { ExitCode::FAILURE };
    }
    let traces = match telemetry() {
        Ok(traces) => traces,
        Err(error) => {
            eprintln!("Telemetry: {error:#}");
            return ExitCode::FAILURE;
        }
    };
    let result = run().await;
    if let Some(traces) = traces {
        let _ = traces.shutdown();
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("{error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let (mut term, mut int) = (signal(SignalKind::terminate())?, signal(SignalKind::interrupt())?);
    let config = Config::parse(&Settings::load()?)?;
    // Startup waits for the job store, so it has to be interruptible too.
    let service = tokio::select! {
        service = async_scheduler::start(config) => service?,
        _ = term.recv() => return Ok(()),
        _ = int.recv() => return Ok(()),
    };
    tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} }
    tracing::info!("Stopping: finishing calls in flight");
    service.stop.cancel();
    Ok(service.done.await?)
}

/// Logs to stdout. Traces go to `OTEL_EXPORTER_OTLP_ENDPOINT` (gRPC) when it is set.
fn telemetry() -> Result<Option<SdkTracerProvider>> {
    let logs = tracing_subscriber::fmt::layer().with_ansi(false).with_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")));
    let mut traces = None;
    if std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok_and(|e| !e.is_empty()) {
        global::set_text_map_propagator(TraceContextPropagator::new());
        let exporter = opentelemetry_otlp::SpanExporter::builder().with_tonic().build()?;
        traces = Some(SdkTracerProvider::builder().with_batch_exporter(exporter).build());
    }
    let layer = traces.as_ref().map(|t| tracing_opentelemetry::layer().with_tracer(t.tracer("async-scheduler")).with_filter(LevelFilter::INFO));
    tracing_subscriber::registry().with(logs).with(layer).init();
    Ok(traces)
}

/// The container's HEALTHCHECK: the image has no shell or curl.
fn healthy() -> Result<bool> {
    let ports = std::env::var("ASPNETCORE_HTTP_PORTS").unwrap_or_default();
    let port = ports.split(';').next().and_then(|p| p.parse().ok()).unwrap_or(8080);
    let mut stream = TcpStream::connect(("localhost", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply)?;
    Ok(reply.starts_with("HTTP/1.1 200"))
}
