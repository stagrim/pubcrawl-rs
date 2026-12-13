use std::time::Duration;

use axum::{
    Json,
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::IntoResponse,
};
use serde::Serialize;
use utoipa::ToSchema;

use crate::{AppState, db};

/// Thresholds used by [`readyz`] to decide whether this replica is healthy and in sync with Redis.
#[derive(Clone, Copy, Debug)]
pub struct ReadyConfig {
    pub max_version_lag: u64,
    pub max_stall: Duration,
    pub max_poll_age: Duration,
    pub max_flush_delay: Duration,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct HealthResponse {
    status: &'static str,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct ReadyResponse {
    status: &'static str,
    initialized: bool,
    connected: bool,
    redis_version: Option<u64>,
    ingested_version: u64,
    pubs_published_version: u64,
    count_published_version: u64,
    version_lag: Option<u64>,
    last_stream_id: String,
    last_poll_age_ms: u64,
    last_progress_age_ms: u64,
}

fn no_store_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers
}

struct ReadinessInput {
    initialized: bool,
    connected: bool,
    redis_version: Option<u64>,
    ingested_version: u64,
    pubs_published_version: u64,
    count_published_version: u64,
    last_poll_age: Duration,
    last_progress_age: Duration,
}

/// Pure readiness decision logic separated from I/O so every sync/stall state can be unit-tested.
fn evaluate_readiness(input: &ReadinessInput, cfg: &ReadyConfig) -> (StatusCode, &'static str) {
    if !input.initialized {
        return (StatusCode::SERVICE_UNAVAILABLE, "initializing");
    }
    if !input.connected {
        return (StatusCode::SERVICE_UNAVAILABLE, "disconnected");
    }
    if input.last_poll_age > cfg.max_poll_age {
        return (StatusCode::SERVICE_UNAVAILABLE, "reader_stalled");
    }

    match input.redis_version {
        None => (StatusCode::SERVICE_UNAVAILABLE, "redis_unreachable"),
        Some(rv) if input.ingested_version > rv => (StatusCode::SERVICE_UNAVAILABLE, "out_of_sync"),
        Some(rv) => {
            let lag = rv - input.ingested_version;
            let ingest_in_sync = lag == 0
                || (lag <= cfg.max_version_lag && input.last_progress_age <= cfg.max_stall);
            let flush_stalled = (input.ingested_version > input.pubs_published_version
                || input.ingested_version > input.count_published_version)
                && input.last_progress_age > cfg.max_flush_delay;

            if !ingest_in_sync {
                (StatusCode::SERVICE_UNAVAILABLE, "out_of_sync")
            } else if flush_stalled {
                (StatusCode::SERVICE_UNAVAILABLE, "flush_stalled")
            } else {
                (StatusCode::OK, "ok")
            }
        }
    }
}

/// Kubernetes liveness probe (`GET /healthz`): confirms the HTTP server is responsive.
#[utoipa::path(
    get,
    path = "/healthz",
    tag = "Health",
    responses(
        (status = 200, description = "Server is responsive", body = HealthResponse)
    )
)]
pub async fn healthz() -> impl IntoResponse {
    (
        StatusCode::OK,
        no_store_headers(),
        Json(HealthResponse { status: "ok" }),
    )
}

/// Kubernetes readiness & sync probe (`GET /readyz`): verifies initial load, stream reader
/// connectivity/heartbeat, live Redis `pub_version` lag, and flush freshness. Returns `503`
/// whenever this replica falls out of sync.
#[utoipa::path(
    get,
    path = "/readyz",
    tag = "Health",
    responses(
        (status = 200, description = "Replica is initialized and in sync with Redis", body = ReadyResponse),
        (status = 503, description = "Replica is initializing, disconnected, or lagging behind Redis", body = ReadyResponse)
    )
)]
pub async fn readyz(State(mut state): State<AppState>) -> impl IntoResponse {
    let sync = state.sync_status.borrow().clone();
    let cache = state.pubs.borrow().clone();
    let cfg = state.ready_config;

    let last_poll_age = sync.last_poll_at.elapsed();
    let last_progress_age = sync.last_progress_at.elapsed();

    let redis_version = match tokio::time::timeout(
        Duration::from_secs(1),
        db::get_redis_version(&mut state.con),
    )
    .await
    {
        Ok(Ok(v)) => Some(v),
        Ok(Err(e)) => {
            eprintln!("readyz: failed to read Redis pub_version: {e}");
            None
        }
        Err(_) => {
            eprintln!("readyz: timed out reading Redis pub_version");
            None
        }
    };

    let version_lag = redis_version.map(|rv| rv.saturating_sub(sync.ingested_version));

    let (http_status, status_label) = evaluate_readiness(
        &ReadinessInput {
            initialized: sync.initialized,
            connected: sync.connected,
            redis_version,
            ingested_version: sync.ingested_version,
            pubs_published_version: cache.pubs_version,
            count_published_version: cache.count_version,
            last_poll_age,
            last_progress_age,
        },
        &cfg,
    );

    (
        http_status,
        no_store_headers(),
        Json(ReadyResponse {
            status: status_label,
            initialized: sync.initialized,
            connected: sync.connected,
            redis_version,
            ingested_version: sync.ingested_version,
            pubs_published_version: cache.pubs_version,
            count_published_version: cache.count_version,
            version_lag,
            last_stream_id: sync.last_stream_id,
            last_poll_age_ms: last_poll_age.as_millis() as u64,
            last_progress_age_ms: last_progress_age.as_millis() as u64,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_cfg() -> ReadyConfig {
        ReadyConfig {
            max_version_lag: 500,
            max_stall: Duration::from_secs(2),
            max_poll_age: Duration::from_secs(5),
            max_flush_delay: Duration::from_secs(4),
        }
    }

    fn base_input() -> ReadinessInput {
        ReadinessInput {
            initialized: true,
            connected: true,
            redis_version: Some(100),
            ingested_version: 100,
            pubs_published_version: 100,
            count_published_version: 100,
            last_poll_age: Duration::from_millis(50),
            last_progress_age: Duration::from_millis(50),
        }
    }

    #[test]
    fn exact_sync_is_ok() {
        let (code, label) = evaluate_readiness(&base_input(), &default_cfg());
        assert_eq!(code, StatusCode::OK);
        assert_eq!(label, "ok");
    }

    #[test]
    fn small_inflight_lag_under_active_traffic_is_ok() {
        let mut input = base_input();
        input.redis_version = Some(150);
        input.ingested_version = 120;
        input.last_progress_age = Duration::from_millis(100);
        let (code, label) = evaluate_readiness(&input, &default_cfg());
        assert_eq!(code, StatusCode::OK);
        assert_eq!(label, "ok");
    }

    #[test]
    fn stalled_lag_or_excessive_lag_is_out_of_sync() {
        let mut stalled = base_input();
        stalled.redis_version = Some(101);
        stalled.ingested_version = 100;
        stalled.last_progress_age = Duration::from_secs(3);
        let (code, label) = evaluate_readiness(&stalled, &default_cfg());
        assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(label, "out_of_sync");

        let mut huge_lag = base_input();
        huge_lag.redis_version = Some(1000);
        huge_lag.ingested_version = 100;
        let (code, label) = evaluate_readiness(&huge_lag, &default_cfg());
        assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(label, "out_of_sync");
    }

    #[test]
    fn redis_reset_ahead_local_version_is_out_of_sync() {
        let mut input = base_input();
        input.redis_version = Some(5);
        input.ingested_version = 100;
        let (code, label) = evaluate_readiness(&input, &default_cfg());
        assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(label, "out_of_sync");
    }

    #[test]
    fn detects_disconnected_stalled_reader_and_stalled_flush() {
        let mut disconn = base_input();
        disconn.connected = false;
        assert_eq!(
            evaluate_readiness(&disconn, &default_cfg()),
            (StatusCode::SERVICE_UNAVAILABLE, "disconnected")
        );

        let mut reader_stalled = base_input();
        reader_stalled.last_poll_age = Duration::from_secs(10);
        assert_eq!(
            evaluate_readiness(&reader_stalled, &default_cfg()),
            (StatusCode::SERVICE_UNAVAILABLE, "reader_stalled")
        );

        let mut flush_stalled = base_input();
        flush_stalled.pubs_published_version = 90;
        flush_stalled.last_progress_age = Duration::from_secs(6);
        assert_eq!(
            evaluate_readiness(&flush_stalled, &default_cfg()),
            (StatusCode::SERVICE_UNAVAILABLE, "flush_stalled")
        );
    }
}
