// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
/// Provides profilers for TiKV.
pub mod profile;
use std::{
    marker::PhantomData,
    time::{Duration, Instant},
};

use collections::HashMap;
use futures::compat::Compat01As03;
use hyper::{Body, Request, Response, StatusCode};
pub use profile::start_one_cpu_profile;
use tikv_util::timer::GLOBAL_TIMER_HANDLE;

use crate::config::LogLevel;

static TIMER_CANCELED: &str = "tokio timer canceled";

// Bound the time spent holding the process-wide profiler well within the timer
// wheel's range.
const MAX_CPU_PROFILE_SECONDS: u64 = 300;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[allow(dead_code)]
struct LogLevelRequest {
    pub log_level: LogLevel,
}

/// Validates the CPU profiler's timer parameters for both HTTP frontends.
/// Captures default to 10 seconds and may last up to five minutes.
pub fn parse_cpu_profile_query(query: &str) -> Result<(Instant, i32), String> {
    let params: HashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let seconds = params
        .get("seconds")
        .map_or(Ok(10), |v| v.parse::<u64>())
        .map_err(|e| e.to_string())?;
    if seconds > MAX_CPU_PROFILE_SECONDS {
        return Err("seconds is too large".to_owned());
    }
    // Use 99 Hz by default to avoid synchronizing with periodic work.
    let frequency = params
        .get("frequency")
        .map_or(Ok(99), |v| v.parse::<i32>())
        .map_err(|e| e.to_string())?;
    // pprof divides by the frequency when setting up the sampling timer.
    if !(1..=1000).contains(&frequency) {
        return Err("frequency must be between 1 and 1000 Hz".to_owned());
    }
    let deadline = Instant::now()
        .checked_add(Duration::from_secs(seconds))
        .ok_or_else(|| "seconds is too large".to_owned())?;
    Ok((deadline, frequency))
}

pub struct StatusServer<E, R> {
    _router: R,
    _snap: PhantomData<E>,
}

impl<E, R> StatusServer<E, R>
where
    E: 'static,
    R: 'static + Send,
{
    pub async fn dump_cpu_prof_to_resp(req: Request<Body>) -> hyper::Result<Response<Body>> {
        let (deadline, frequency) = match parse_cpu_profile_query(req.uri().query().unwrap_or("")) {
            Ok(params) => params,
            Err(err) => return Ok(make_response(StatusCode::BAD_REQUEST, err)),
        };

        let prototype_content_type: hyper::http::HeaderValue =
            hyper::http::HeaderValue::from_str("application/protobuf").unwrap();
        let output_protobuf = req.headers().get("Content-Type") == Some(&prototype_content_type);

        let timer = GLOBAL_TIMER_HANDLE.delay(deadline);
        let end = async move {
            Compat01As03::new(timer)
                .await
                .map_err(|_| TIMER_CANCELED.to_owned())
        };
        match start_one_cpu_profile(end, frequency, output_protobuf).await {
            Ok(body) => {
                info!("dump cpu profile successfully");
                let mut response = Response::builder()
                    .header(
                        "Content-Disposition",
                        "attachment; filename=\"cpu_profile\"",
                    )
                    .header("Content-Length", body.len());
                response = if output_protobuf {
                    response.header("Content-Type", mime::APPLICATION_OCTET_STREAM.to_string())
                } else {
                    response.header("Content-Type", mime::IMAGE_SVG.to_string())
                };
                Ok(response.body(body.into()).unwrap())
            }
            Err(e) => {
                info!("dump cpu profile fail: {}", e);
                Ok(make_response(StatusCode::INTERNAL_SERVER_ERROR, e))
            }
        }
    }
}

fn make_response<T>(status_code: StatusCode, message: T) -> Response<Body>
where
    T: Into<Body>,
{
    Response::builder()
        .status(status_code)
        .body(message.into())
        .unwrap()
}
