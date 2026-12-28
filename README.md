# async-scheduler (Rust)

A small HTTP service that **calls your URLs later**: once, after a delay, at a time, or on a cron. Jobs are kept in
Redis, survive restarts, and are retried when your endpoint fails. It is the Rust successor to the .NET
[async-scheduler](https://github.com/K-AI-SEA/async-scheduler), with the same `/v1` API and no Hangfire.

> **Status:** new, not yet used in production.

```bash
docker run -p 8080:8080 bklooste/async-scheduler-rs      # in-memory: jobs are lost on restart
curl -X POST "localhost:8080/v1/jobs/http/enqueue?delay=10&destinationUrl=http://my-app/expire" -d '{"id":1}'
```

## High-speed callbacks

It is fast enough for time-critical callbacks, not only background work: expiring an offer, closing a market or rolling back a price
at an exact moment. Due times have millisecond precision, a job is never early, and callbacks typically arrive within a few
milliseconds of being due. An immediate job costs a millisecond or two, so it also works as a durable, retrying way to call
another service without waiting for it.

Milliseconds from the due time (or the enqueue request) to the callback arriving, 60 calls each on one machine with Redis
([checks/latency.py](checks/latency.py)):

| | .NET 0.3.27, p50 / p99 | Rust, p50 / p99 |
|---|---|---|
| Run now | 7.5 / 20.9 | 1.6 / 2.6 |
| Scheduled | 1280 / 1963 | 3.2 / 4.3 |

Your network, and a full worker pool, add to this. Set the `WorkerCount` settings above the number of calls you expect to
have in flight at once.

## API

The request's body and headers are forwarded to `destinationUrl`, except `Host`, `Content-*` (the `Content-Type` is
kept), `Accept-Encoding` and connection headers. `method` defaults to `POST`. Job ids are JSON strings.

| Route | Query | |
|---|---|---|
| `POST /v1/jobs/http/enqueue` | `destinationUrl`, `delay`? (s), `method`?, `queue`? (`default`\|`async`), `timeout`? (s), `jobKey`?, `owner`?, `keepResult`?, `resultTtl`? (s), `attempts`? | Run now or after `delay` |
| `POST /v1/jobs/http/schedule` | `destinationUrl`, `scheduledTime` (ISO 8601, UTC without an offset), `method`? | Run at a time |
| `POST /v1/jobs/http/recurring` | `destinationUrl`, `cron`, `name`?, `id`?, `method`? | Create or replace `{name}-{id}` |
| `GET /v1/jobs/{jobKey}/result` | `userId`?, `wait`? (s) | A kept result, or `202` while running |
| `GET /v1/jobs/background` | `state` (`failed`\|`retrying`\|`pending`\|`succeeded`), `offset`?, `limit`? | `{total, jobs: [...], counts: {failed, retrying, pending, succeeded}}`, latest first (`pending`: soonest first) |
| `GET /v1/jobs/background/{id}` | | One job |
| `POST /v1/jobs/background/{id}/retry` | | Run a failed or retrying job now. `409` in any other state |
| `DELETE /v1/jobs/background/{id}` | | Cancel. A call in flight is dropped |
| `GET /v1/jobs/recurring` | | All recurring jobs |
| `POST /v1/jobs/recurring/{id}/trigger` | | Run one now. Returns the job id |
| `DELETE /v1/jobs/recurring/{id}` | | Always `200` |
| `GET /health` | | `503` while Redis is unreachable |
| `GET /swagger/v1/swagger.json` | | The `/v1` routes as an OpenAPI 3.1 document ([src/openapi.json](src/openapi.json), written by hand) |

A job looks like this. Its headers and body are never returned, since they may hold credentials.

```json
{ "id": "…", "state": "Retrying", "queue": "default", "url": "http://my-app/expire", "method": "POST", "failedAttempts": 1,
  "lastError": "500", "createdAt": "…", "updatedAt": "…", "nextAttemptAt": "…" }
```

**Delivery is at least once**, so make endpoints idempotent. A job is never early. `2xx` and `404` (the target is
gone) are done. Anything else is retried after about 1 s, 5 s, 15 s, 1 min, 3 min, … 2 h, ten times over about 4.5 hours, and
then `Failed`. Failed jobs are kept for 30 days, finished ones for one.

**Kept results** (`jobKey` + `keepResult=true`): any `2xx`-`4xx` is the answer; `5xx`, timeouts and connection errors are
retried until `attempts` (default 3) are used, and the last outcome is stored for `resultTtl` (default 3600 s). The read returns
the target's status, content type and body, or `502 {handle, state, error}` with `Timeout`, `ConnectionError` or
`ResultTooLarge`. `X-Job-State` tells which. `userId` must equal the job's `owner`, else `404`. Repeating a `jobKey`
returns the existing job's id.

**Cron** has five fields, or six with leading seconds, in UTC. Slots missed while nothing was running fire once.

The service has no authentication: keep it on a private network, and authorize admin access in front of it.

## Configuration

Environment variables (`Section__Key`) override a JSON file, `/config/appsettings.json` or the one named by `CONFIG_FILE`
(which must exist). `Section__Key_FILE` reads a value from a mounted secret. Invalid configuration fails startup.

| Variable | Default | |
|---|---|---|
| `Scheduler__Storage` | `InMemory` | `InMemory` or `Redis` |
| `Scheduler__RedisConnectionString` | | `host:6379,password=…,ssl=true` or `redis://…`. One host: no Sentinel or Cluster |
| `Scheduler__RedisPrefix` | `scheduler:{jobs}:` | Must contain a `{hash tag}`. One per environment |
| `Scheduler__WorkerCount` | `100` | Calls at once per replica, default queue |
| `Scheduler__AsyncWorkerCount` | `100` | The same for the `async` queue |
| `Scheduler__CallbackTimeoutSeconds` | `30` | Per call, and the most a job's `timeout` may ask for |
| `Scheduler__LeaseSeconds` | `30` | How long after a crash a running job is taken over. Renewed while the call runs |
| `Scheduler__MaxResultBytes` | `1048576` | Largest kept result |
| `Scheduler__MaxWaitSeconds` | `50` | Cap on `wait` |
| `Scheduler__ReconcileConfigJobs` | `true` | Remove recurring jobs that have left the `Jobs` config |
| `Jobs__N__Id/Cron/Url/Method` | | Recurring jobs, applied at startup. Optional: `Headers__<name>`, `Attempts` (1-11, `1` never retries) and `Timeout` (s) |
| `Callers__N__Name/Key/Destinations__M` | | When set, `/v1` needs `/c/{key}/v1/…`, and a job may only call its caller's destinations |
| `ASPNETCORE_HTTP_PORTS` | `8080` | Port (the .NET service's name, kept for compatibility) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | | OTLP collector (gRPC), such as `http://collector:4317`. Turns on [traces and metrics](#traces-and-metrics) |
| `Scheduler__DetailedMetrics` | `false` | More metrics, and more attributes on them |
| `RUST_LOG` | `info` | Log filter |

## Traces and metrics

Off until `OTEL_EXPORTER_OTLP_ENDPOINT` is set. They are sent in the background: if the collector is slow or down, telemetry is
lost and calls are not affected. The standard OpenTelemetry variables apply; these are the useful ones:

| Variable | Default | |
|---|---|---|
| `OTEL_SERVICE_NAME` | `unknown_service:async-scheduler` | |
| `OTEL_RESOURCE_ATTRIBUTES` | | `key=value,…` on everything sent. `service.instance.id` is random unless set here |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on` | `parentbased_traceidratio` samples a share of the jobs that arrive without a trace. A caller's own decision is always kept by the `parentbased_` samplers |
| `OTEL_TRACES_SAMPLER_ARG` | `1.0` | That share, 0 to 1 |
| `OTEL_METRIC_EXPORT_INTERVAL` | `60000` | Milliseconds |
| `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` | `cumulative` | `delta` for backends that add up what they receive |
| `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER` | `otlp` | `none` turns one off |

**A job is part of its caller's trace** (`traceparent`): the request that adds it is a span, each attempt is a child of that span, and the
target gets the attempt as its parent. That holds however long the delay is, so a trace can be as long as the job's life. Each firing
of a recurring job is a trace of its own.

| Metric | Attributes | |
|---|---|---|
| `scheduler.callbacks` | `queue`, `outcome` | Callbacks made. `succeeded`, `retrying` (failed, will be tried again) or `failed` (given up) |
| `scheduler.callback.duration` | `queue`, `outcome` | Histogram, seconds |
| `scheduler.callback.lateness` | `queue` | Histogram, seconds from the due time to the start of the call |
| `scheduler.queue.backlog` | `queue` | Jobs that are due and not started. Above 0 for long: raise the `WorkerCount` settings |
| `scheduler.jobs.failed` | | Failed jobs now kept, as `GET /v1/jobs/background` lists them |

The last two are read from the store, so every replica reports the same number: take the maximum, not the sum.
`Scheduler__DetailedMetrics=true` adds `http.response.status_code` or `error.type` to the first two, `scheduler.jobs.retrying`, and
`scheduler.store.duration` (by Redis `operation`).

## Coming from the .NET version

- **Pending jobs do not carry over.** Let them finish or create them again. Keys are separate even under the same prefix.
- No dashboard: use the jobs API. No Postgres. `Scheduler__Dashboard*`, `PollIntervalSeconds`, `ServerTimeoutSeconds` and
  `InvisibilityTimeoutSeconds` are ignored, with a warning.
- Delays and scheduled times have millisecond precision; they were rounded up to a second.
- First retries come sooner (1 s, was 15-45 s).
- `destinationUrl` is unescaped once, so an escaped `&` or `/` inside it survives. Twice-escaped URLs still work.
- Traces cover adding a job and its callbacks, not Redis.

## How it works

A queue is a Redis sorted set of job ids by due time. A worker loop claims what is due, then sleeps until the next job is, or
until Redis pub/sub says an earlier one was added. Claiming moves the job's time to the end of its lease, so a crashed worker's job
simply becomes due again. Every state change is one call to [store.lua](src/store.lua), timed by Redis's clock.

## Development

```bash
docker run -d -p 6379:6379 redis:7-alpine
TEST_REDIS=localhost:6379 cargo test         # without TEST_REDIS, only the in-memory store is tested
docker build -t async-scheduler-rs:check . && python3 checks/reliability.py
```

Every push to `main` that passes CI publishes `bklooste/async-scheduler-rs:0.1.<run>` and `:latest` for `linux/amd64` and
`linux/arm64`. Pin a version in production.

[MIT](LICENSE)
