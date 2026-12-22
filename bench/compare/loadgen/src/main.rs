//! Fixed-concurrency load generator for the relay comparison. It drives either relay the same way:
//! keep-alive connections, a pre-generated plan of requests rotated over every task, and a latency histogram.
//!
//! `loadgen URL PLAN CONCURRENCY WARMUP_SECS RUN_SECS [REQUESTS]` where PLAN is a JSON-lines file of
//! `{"key": "...", "body": "...", "etag": "..."}` (`etag` optional, sent as `If-None-Match`). It prints one JSON line:
//! requests per second, p50 and p99 in milliseconds, and the count of each status code. With `REQUESTS` the run sends
//! exactly that many (`RUN_SECS` is then only the upper bound), so that a profile training run is the same every time.

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Deserialize;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("usage: loadgen URL PLAN CONCURRENCY WARMUP_SECS RUN_SECS [REQUESTS]")]
    Usage,
    #[error("the plan could not be read: {0}")]
    Plan(String),
    #[error("the client could not be built: {0}")]
    Client(String),
    #[error("a task failed: {0}")]
    Join(String),
    #[error("the result could not be written: {0}")]
    Output(String),
}

#[derive(Deserialize)]
struct Item {
    key: String,
    body: String,
    #[serde(default)]
    etag: Option<String>,
}

#[derive(Default)]
struct Tally {
    micros: Vec<u32>,
    codes: BTreeMap<String, u64>,
}

/// What every task of a run shares.
#[derive(Clone)]
struct Run {
    client: reqwest::Client,
    url: Arc<str>,
    plan: Arc<Vec<Item>>,
    warm_until: Instant,
    end: Instant,
}

/// The part of the plan one task sends: every `stride`th request from `first`, none at or past `requests`.
#[derive(Clone, Copy)]
struct Share {
    first: usize,
    stride: usize,
    requests: usize,
}

async fn drive(run: Run, share: Share) -> Tally {
    let Run {
        client,
        url,
        plan,
        warm_until,
        end,
    } = run;
    let mut tally = Tally::default();
    let mut at = share.first;
    while at < share.requests && Instant::now() < end {
        let Some(item) = plan.get(at.checked_rem(plan.len()).unwrap_or(0)) else {
            break;
        };
        at = at.saturating_add(share.stride);
        let mut request = client
            .post(url.as_ref())
            .header("X-API-Key", item.key.as_str())
            .header("Content-Type", "application/json")
            .body(item.body.clone());
        if let Some(etag) = &item.etag {
            request = request.header("If-None-Match", etag.as_str());
        }
        let started = Instant::now();
        let outcome = match request.send().await {
            Ok(response) => {
                let code = response.status().as_u16().to_string();
                match response.bytes().await {
                    Ok(_) => code,
                    Err(_) => "body error".to_owned(),
                }
            }
            Err(_) => "request error".to_owned(),
        };
        if started >= warm_until {
            let micros = u32::try_from(started.elapsed().as_micros()).unwrap_or(u32::MAX);
            tally.micros.push(micros);
            let slot = tally.codes.entry(outcome).or_insert(0);
            *slot = slot.saturating_add(1);
        }
    }
    tally
}

fn percentile(sorted: &[u32], per_mille: usize) -> f64 {
    let top = sorted.len().saturating_sub(1);
    let index = top.saturating_mul(per_mille).checked_div(1000).unwrap_or(0);
    sorted
        .get(index)
        .map_or(0.0, |micros| f64::from(*micros) / 1000.0)
}

async fn run() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [url, plan_path, concurrency, warmup, seconds, count @ ..] = args.as_slice() else {
        return Err(Error::Usage);
    };
    let concurrency: usize = concurrency.parse().map_err(|_| Error::Usage)?;
    let warmup: u64 = warmup.parse().map_err(|_| Error::Usage)?;
    let seconds: u64 = seconds.parse().map_err(|_| Error::Usage)?;
    let requests: Option<usize> = match count {
        [] => None,
        [n] => Some(n.parse().map_err(|_| Error::Usage)?),
        _ => return Err(Error::Usage),
    };
    let text = std::fs::read_to_string(plan_path).map_err(|e| Error::Plan(e.to_string()))?;
    let plan: Vec<Item> = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).map_err(|e| Error::Plan(e.to_string())))
        .collect::<Result<_, _>>()?;
    if plan.is_empty() || concurrency == 0 {
        return Err(Error::Usage);
    }
    let plan = Arc::new(plan);
    let url: Arc<str> = Arc::from(url.as_str());
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(concurrency)
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| Error::Client(e.to_string()))?;
    let begin = Instant::now();
    let warm_until = begin
        .checked_add(Duration::from_secs(warmup))
        .unwrap_or(begin);
    let end = warm_until
        .checked_add(Duration::from_secs(seconds))
        .unwrap_or(warm_until);
    let shared = Run {
        client,
        url,
        plan,
        warm_until,
        end,
    };
    let tasks: Vec<_> = (0..concurrency)
        .map(|first| {
            let share = Share {
                first,
                stride: concurrency,
                requests: requests.unwrap_or(usize::MAX),
            };
            tokio::spawn(drive(shared.clone(), share))
        })
        .collect();
    let mut micros: Vec<u32> = Vec::new();
    let mut codes: BTreeMap<String, u64> = BTreeMap::new();
    for task in tasks {
        let tally = task.await.map_err(|e| Error::Join(e.to_string()))?;
        micros.extend(tally.micros);
        for (code, count) in tally.codes {
            let slot = codes.entry(code).or_insert(0);
            *slot = slot.saturating_add(count);
        }
    }
    let elapsed = requests.map(|_| warm_until.elapsed().as_secs_f64());
    micros.sort_unstable();
    let total = u64::try_from(micros.len()).unwrap_or(u64::MAX);
    let rps = f64::from(u32::try_from(total).unwrap_or(u32::MAX))
        / elapsed.unwrap_or_else(|| f64::from(u32::try_from(seconds).unwrap_or(1)));
    let result = serde_json::json!({
        "requests": total,
        "rps": rps,
        "p50_ms": percentile(&micros, 500),
        "p99_ms": percentile(&micros, 990),
        "codes": codes,
    });
    writeln!(std::io::stdout().lock(), "{result}").map_err(|e| Error::Output(e.to_string()))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            let _ = writeln!(std::io::stderr().lock(), "{err}");
            std::process::ExitCode::FAILURE
        }
    }
}
