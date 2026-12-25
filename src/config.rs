//! Configuration, compatible with the .NET service: a JSON file, then `Section__Key` environment variables, then
//! `Section__Key_FILE` secrets, each overriding the one before. Anything invalid fails startup.
use std::{collections::BTreeMap, path::Path, str::FromStr, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use reqwest::header::{HeaderName, HeaderValue};
use serde_json::Value;
use tracing::warn;
use url::Url;

const DEFAULT_FILE: &str = "/config/appsettings.json";
/// Settings of the .NET service that no longer do anything.
const RETIRED: [&str; 8] = [
    "PostgresConnectionString",
    "ServerTimeoutSeconds",
    "PollIntervalSeconds",
    "InvisibilityTimeoutSeconds",
    "DashboardEnabled",
    "DashboardAuthMode",
    "DashboardUsername",
    "DashboardPassword",
];

pub struct Config {
    pub port: u16,
    /// `None` keeps jobs in memory.
    pub redis: Option<String>,
    pub redis_prefix: String,
    pub worker_count: usize,
    pub async_worker_count: usize,
    pub max_result_bytes: usize,
    pub max_wait: Duration,
    pub callback_timeout: Duration,
    pub lease: Duration,
    pub reconcile_config_jobs: bool,
    pub detailed_metrics: bool,
    pub jobs: Vec<JobConfig>,
    pub callers: Vec<Caller>,
}

pub struct JobConfig {
    pub id: String,
    pub cron: String,
    pub url: String,
    pub method: String,
    pub headers: Vec<(String, String)>,
    pub attempts: Option<u32>,
    pub timeout: Option<u64>,
}

pub struct Caller {
    pub name: String,
    pub key: String,
    pub destinations: Vec<Url>,
}

/// Flat settings, keyed like `scheduler:workercount` and `jobs:0:id`. Keys are case-insensitive.
#[derive(Default)]
pub struct Settings(BTreeMap<String, String>);

impl Settings {
    pub fn load() -> Result<Self> {
        let mut settings = Self::default();
        let required = std::env::var("CONFIG_FILE").ok().filter(|p| !p.trim().is_empty());
        let path = Path::new(required.as_deref().unwrap_or(DEFAULT_FILE));
        ensure!(!path.is_dir(), "Config file {} is a directory. Docker creates one when the host file of a mount does not exist", path.display());
        if required.is_some() || path.exists() {
            let json = std::fs::read_to_string(path).with_context(|| format!("Config file {}", path.display()))?;
            let json = serde_json::from_str(json.trim_start_matches('\u{feff}')).with_context(|| format!("Config file {}", path.display()))?;
            settings.add_json("", &json);
        }
        let env: Vec<_> = std::env::vars_os().filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?))).collect();
        for (key, value) in &env {
            settings.set(key, value.clone());
        }
        for (name, path) in env.iter().filter(|(k, _)| k != "CONFIG_FILE") {
            if let Some(key) = name.strip_suffix("_FILE") {
                let secret = std::fs::read_to_string(path).with_context(|| format!("{name} points at {path}"))?;
                settings.set(key, secret.trim().to_owned());
            }
        }
        Ok(settings)
    }

    /// `key` uses `__` or `:` between its parts.
    pub fn set(&mut self, key: &str, value: impl Into<String>) {
        self.0.insert(key.replace("__", ":").to_lowercase(), value.into());
    }

    fn add_json(&mut self, key: &str, value: &Value) {
        let child = |name: &str| if key.is_empty() { name.to_owned() } else { format!("{key}:{name}") };
        match value {
            Value::Object(fields) => fields.iter().for_each(|(name, v)| self.add_json(&child(name), v)),
            Value::Array(items) => items.iter().enumerate().for_each(|(i, v)| self.add_json(&child(&i.to_string()), v)),
            Value::Null => {}
            Value::String(s) => self.set(key, s.clone()),
            other => self.set(key, other.to_string()),
        }
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(&key.to_lowercase()).map(|v| v.trim()).filter(|v| !v.is_empty())
    }

    fn text(&self, key: &str) -> String {
        self.get(key).unwrap_or_default().to_owned()
    }

    fn number<T: FromStr + PartialOrd + std::fmt::Display>(&self, name: &str, default: T, min: T, max: T) -> Result<T> {
        Ok(self.optional_number(&format!("Scheduler:{name}"), min, max)?.unwrap_or(default))
    }

    fn optional_number<T: FromStr + PartialOrd + std::fmt::Display>(&self, key: &str, min: T, max: T) -> Result<Option<T>> {
        let Some(value) = self.get(key) else { return Ok(None) };
        match value.parse::<T>() {
            Ok(n) if n >= min && n <= max => Ok(Some(n)),
            _ => bail!("{key} must be a number from {min} to {max}, not '{value}'"),
        }
    }

    fn flag(&self, name: &str, default: bool) -> Result<bool> {
        match self.get(&format!("Scheduler:{name}")).map(str::to_lowercase).as_deref() {
            None => Ok(default),
            Some("true") => Ok(true),
            Some("false") => Ok(false),
            Some(other) => bail!("Scheduler:{name} must be true or false, not '{other}'"),
        }
    }

    /// The entries directly under `key`, such as a job's headers.
    fn fields(&self, key: &str) -> Vec<(String, String)> {
        let prefix = format!("{}:", key.to_lowercase());
        self.0.iter().filter_map(|(k, v)| Some((k.strip_prefix(&prefix)?.to_owned(), v.clone()))).collect()
    }

    /// The keys of a list's entries, in order: `jobs:0`, `jobs:1`, ...
    fn entries(&self, list: &str) -> Vec<String> {
        let prefix = format!("{}:", list.to_lowercase());
        let mut indexes: Vec<u32> = self.0.keys().filter_map(|k| k.strip_prefix(&prefix)?.split(':').next()?.parse().ok()).collect();
        indexes.sort_unstable();
        indexes.dedup();
        indexes.into_iter().map(|i| format!("{prefix}{i}")).collect()
    }
}

impl Config {
    pub fn parse(s: &Settings) -> Result<Self> {
        let redis = match s.get("Scheduler:Storage").map(str::to_lowercase).as_deref() {
            None | Some("inmemory") => None,
            Some("redis") => {
                Some(s.get("Scheduler:RedisConnectionString").context("Scheduler:RedisConnectionString is required when Storage=Redis")?.to_owned())
            }
            Some(other) => bail!("Scheduler:Storage must be InMemory or Redis, not '{other}'"),
        };
        let redis_prefix = s.get("Scheduler:RedisPrefix").unwrap_or("scheduler:{jobs}:").to_owned();
        ensure!(
            redis_prefix.split_once('{').and_then(|(_, rest)| rest.split_once('}')).is_some_and(|(tag, _)| !tag.is_empty()),
            "Scheduler:RedisPrefix must contain a hash tag, such as '{{jobs}}'"
        );
        for name in RETIRED.iter().filter(|name| s.get(&format!("Scheduler:{name}")).is_some()) {
            warn!("Scheduler__{name} is ignored: this version has no such setting");
        }
        Ok(Self {
            port: match s.get("ASPNETCORE_HTTP_PORTS") {
                Some(ports) => ports.split(';').next().unwrap_or_default().parse().context("ASPNETCORE_HTTP_PORTS")?,
                None => 8080,
            },
            redis,
            // Our own names under the prefix, so it can never collide with the .NET service's keys.
            redis_prefix: format!("{redis_prefix}rs:"),
            worker_count: s.number("WorkerCount", 100, 1, 10_000)?,
            async_worker_count: s.number("AsyncWorkerCount", 100, 1, 10_000)?,
            max_result_bytes: s.number("MaxResultBytes", 1 << 20, 1024, 64 << 20)?,
            max_wait: Duration::from_secs(s.number("MaxWaitSeconds", 50, 0, 3600)?),
            callback_timeout: Duration::from_secs(s.number("CallbackTimeoutSeconds", 30, 1, 3600)?),
            lease: Duration::from_secs(s.number("LeaseSeconds", 30, 5, 3600)?),
            reconcile_config_jobs: s.flag("ReconcileConfigJobs", true)?,
            detailed_metrics: s.flag("DetailedMetrics", false)?,
            jobs: s.entries("Jobs").iter().map(|e| job(s, e)).collect::<Result<_>>()?,
            callers: s.entries("Callers").iter().map(|e| caller(s, e)).collect::<Result<_>>()?,
        })
    }
}

fn job(s: &Settings, entry: &str) -> Result<JobConfig> {
    let field = |name: &str| s.text(&format!("{entry}:{name}"));
    let job = JobConfig {
        id: field("Id"),
        cron: field("Cron"),
        url: field("Url"),
        method: s.get(&format!("{entry}:Method")).unwrap_or("POST").into(),
        headers: s.fields(&format!("{entry}:Headers")),
        attempts: s.optional_number(&format!("{entry}:Attempts"), 1, 11)?,
        timeout: s.optional_number(&format!("{entry}:Timeout"), 1, 3600)?,
    };
    let headers_valid = job.headers.iter().all(|(k, v)| HeaderName::from_bytes(k.as_bytes()).is_ok() && HeaderValue::from_str(v).is_ok());
    ensure!(
        !job.id.is_empty() && http_url(&job.url).is_some() && crate::cron::next(&job.cron, 0).is_ok() && is_method(&job.method) && headers_valid,
        "Invalid Jobs entry '{}': Id, a valid Cron, an absolute http(s) Url, and valid Method and Headers are required",
        job.id
    );
    Ok(job)
}

fn caller(s: &Settings, entry: &str) -> Result<Caller> {
    let (name, key) = (s.text(&format!("{entry}:Name")), s.text(&format!("{entry}:Key")));
    ensure!(!name.is_empty() && key.len() >= 16, "Invalid Callers entry '{name}': Name and a Key of at least 16 characters are required");
    let destinations = s.entries(&format!("{entry}:Destinations")).into_iter().map(|d| {
        let d = s.text(&d);
        http_url(&d)
            .filter(|u| u.username().is_empty() && u.password().is_none())
            .with_context(|| format!("Invalid Callers entry '{name}': destination '{d}' is not an absolute http(s) URL"))
    });
    let destinations = destinations.collect::<Result<Vec<_>>>()?;
    ensure!(!destinations.is_empty(), "Invalid Callers entry '{name}': at least one Destinations entry is required");
    Ok(Caller { name, key, destinations })
}

impl Caller {
    /// Same scheme, host and port, and a path under one of the caller's destinations, on a `/` boundary.
    pub fn allows(&self, target: &Url) -> bool {
        target.username().is_empty()
            && target.password().is_none()
            && self.destinations.iter().any(|d| {
                let rest = target.path().strip_prefix(d.path());
                d.origin() == target.origin() && rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('/') || d.path().ends_with('/'))
            })
    }
}

pub fn http_url(s: &str) -> Option<Url> {
    // The url crate also reads "http:host"; only the usual form is accepted here.
    Url::parse(s).ok().filter(|u| matches!(u.scheme(), "http" | "https") && s.contains("://"))
}

pub fn is_method(s: &str) -> bool {
    reqwest::Method::from_bytes(s.as_bytes()).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(pairs: &[(&str, &str)]) -> Result<Config> {
        let mut settings = Settings::default();
        pairs.iter().for_each(|(k, v)| settings.set(k, *v));
        Config::parse(&settings)
    }

    #[test]
    fn json_and_environment_merge_by_position_and_ignore_case() {
        let mut s = Settings::default();
        s.add_json(
            "",
            &serde_json::json!({ "Scheduler": { "WorkerCount": 3 }, "Jobs": [
            { "Id": "a", "Cron": "0 2 * * *", "Url": "http://x/a" }, { "Id": "b", "Cron": "0 3 * * *", "Url": "http://x/b", "Method": "GET" } ] }),
        );
        s.set("SCHEDULER__WORKERCOUNT", "7");
        s.set("Jobs__0__Url", "http://y/a");
        let c = Config::parse(&s).unwrap();
        assert_eq!(c.worker_count, 7);
        assert_eq!(
            c.jobs.iter().map(|j| (j.id.as_str(), j.url.as_str(), j.method.as_str())).collect::<Vec<_>>(),
            [("a", "http://y/a", "POST"), ("b", "http://x/b", "GET")]
        );
    }

    #[test]
    fn list_entries_keep_numeric_order() {
        let mut s = Settings::default();
        (0..12).for_each(|i| s.set(&format!("L__{i}"), "x"));
        assert_eq!(s.entries("L")[9..], ["l:9", "l:10", "l:11"]);
    }

    #[test]
    fn invalid_settings_fail() {
        for (pairs, expected) in [
            (vec![("Scheduler__Storage", "Redis")], "RedisConnectionString is required"),
            (vec![("Scheduler__Storage", "Postgres")], "must be InMemory or Redis"),
            (vec![("Scheduler__RedisPrefix", "x:")], "hash tag"),
            (vec![("Scheduler__WorkerCount", "0")], "from 1 to"),
            (vec![("Jobs__0__Id", "a"), ("Jobs__0__Cron", "* * * * *"), ("Jobs__0__Url", "not a url")], "Invalid Jobs entry 'a'"),
            (vec![("Jobs__0__Id", "a"), ("Jobs__0__Cron", "nope"), ("Jobs__0__Url", "http://x")], "Invalid Jobs entry 'a'"),
            (
                vec![("Jobs__0__Id", "a"), ("Jobs__0__Cron", "* * * * *"), ("Jobs__0__Url", "http://x"), ("Jobs__0__Headers__a b", "c")],
                "Invalid Jobs entry 'a'",
            ),
            (vec![("Scheduler__DetailedMetrics", "yes")], "must be true or false"),
            (vec![("Jobs__0__Attempts", "12")], "from 1 to 11"),
            (vec![("Callers__0__Name", "a"), ("Callers__0__Key", "short")], "at least 16"),
            (vec![("Callers__0__Name", "a"), ("Callers__0__Key", "0123456789abcdef")], "at least one Destinations"),
        ] {
            let error = parse(&pairs).err().expect("must fail").to_string();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn destinations_match_on_a_path_boundary() {
        let url = |s: &str| Url::parse(s).unwrap();
        let caller = Caller { name: "a".into(), key: String::new(), destinations: vec![url("http://a:8080/jobs"), url("http://b/x/")] };
        for ok in ["http://a:8080/jobs", "http://a:8080/jobs/1?q=1", "http://A:8080/jobs/", "http://b:80/x/y"] {
            assert!(caller.allows(&url(ok)), "{ok}");
        }
        for bad in [
            "http://a:8080/jobs2",
            "http://a/jobs",
            "https://a:8080/jobs",
            "http://b/x",
            "http://a:8080/jobs/../other",
            "http://u@a:8080/jobs",
            "http://a.evil:8080/jobs",
        ] {
            assert!(!caller.allows(&url(bad)), "{bad}");
        }
    }
}
