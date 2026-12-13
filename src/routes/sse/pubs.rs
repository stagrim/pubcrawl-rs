use std::{convert::Infallible, sync::Arc, time::Duration};

use axum::{
    extract::{Query, State},
    http::{HeaderMap, HeaderName, HeaderValue, header},
    response::{
        IntoResponse, Sse,
        sse::{Event, KeepAlive},
    },
};
use serde::Deserialize;
use tokio::sync::{broadcast::error::RecvError, watch};

use crate::{AppState, r#pub::PubsCache, routes::pubs::pubs_list_partial};

const X_ACCEL_BUFFERING: HeaderName = HeaderName::from_static("x-accel-buffering");
pub(crate) const AHEAD_CLIENT_WAIT: Duration = Duration::from_secs(2);

#[derive(Deserialize, Default)]
pub struct VersionQuery {
    pub v: Option<u64>,
}

/// Response headers that disable reverse-proxy buffering (e.g. NGINX Ingress) on SSE streams.
pub(crate) fn sse_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(X_ACCEL_BUFFERING, HeaderValue::from_static("no"));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers
}

/// Extracts the client's last seen version, preferring the SSE `Last-Event-ID` header over `?v=`.
pub(crate) fn extract_client_version(headers: &HeaderMap, query_v: Option<u64>) -> Option<u64> {
    headers
        .get("last-event-id")
        .and_then(|val| val.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .or(query_v)
}

/// Resolves when server shutdown begins so open SSE connections close cleanly on `SIGTERM`.
pub(crate) async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    if *shutdown_rx.borrow() {
        return;
    }
    let _ = shutdown_rx.wait_for(|v| *v).await;
}

/// If a client connects with a version ahead of this pod (pod switch or Redis reset),
/// waits briefly for the local cache to catch up before deciding whether to send a snapshot.
pub(crate) async fn wait_until_caught_up(
    pubs: &mut watch::Receiver<Arc<PubsCache>>,
    shutdown_rx: &mut watch::Receiver<bool>,
    client_version: Option<u64>,
    timeout: Duration,
    version_of: fn(&PubsCache) -> u64,
) {
    let Some(cv) = client_version else {
        return;
    };
    if version_of(&pubs.borrow()) >= cv {
        return;
    }
    let _ = tokio::time::timeout(timeout, async {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown_rx) => {}
            _ = pubs.wait_for(|c| version_of(c) >= cv) => {}
        }
    })
    .await;
}

/// SSE endpoint (`GET /pub-updates`) streaming 1s-coalesced HTML partials to `/` viewers.
/// Sends a full catch-up snapshot if the client is out of sync or lags past the broadcast buffer.
#[utoipa::path(
    get,
    path = "/pub-updates",
    tag = "Pubs",
    params(
        ("v" = Option<u64>, Query, description = "Client's last known pub_version (overridden by `Last-Event-ID` header on reconnect)")
    ),
    responses(
        (status = 200, description = "Server-Sent Events stream of coalesced HTML partials", content_type = "text/event-stream")
    )
)]
pub async fn pub_updates(
    State(AppState {
        mut pubs,
        pubs_sse_tx,
        mut shutdown_rx,
        ..
    }): State<AppState>,
    Query(VersionQuery { v }): Query<VersionQuery>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let client_version = extract_client_version(&headers, v);

    let stream = async_stream::stream! {
        wait_until_caught_up(
            &mut pubs,
            &mut shutdown_rx,
            client_version,
            AHEAD_CLIENT_WAIT,
            |c| c.pubs_version,
        )
        .await;
        if *shutdown_rx.borrow() {
            return;
        }

        // Subscribe before reading the snapshot so we cannot miss any flush in between.
        let mut rx = pubs_sse_tx.subscribe();
        let cache = pubs.borrow().clone();
        let mut last_sent_version = cache.pubs_version;

        if client_version != Some(cache.pubs_version) {
            yield Ok::<Event, Infallible>(
                Event::default()
                    .id(cache.pubs_version.to_string())
                    .data(pubs_list_partial(cache.rendered_pubs.as_ref()).into_string()),
            );
        }

        loop {
            let msg = tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown_rx) => break,
                res = rx.recv() => res,
            };

            match msg {
                Ok(broadcast) => {
                    if broadcast.version > last_sent_version {
                        last_sent_version = broadcast.version;
                        yield Ok(Event::default()
                            .id(broadcast.version.to_string())
                            .data(broadcast.pubs_html.as_ref()));
                    }
                }
                Err(RecvError::Lagged(_)) => {
                    let cache = pubs.borrow().clone();
                    last_sent_version = last_sent_version.max(cache.pubs_version);
                    yield Ok(Event::default()
                        .id(cache.pubs_version.to_string())
                        .data(pubs_list_partial(cache.rendered_pubs.as_ref()).into_string()));
                }
                Err(RecvError::Closed) => break,
            }
        }
    };

    (
        sse_headers(),
        Sse::new(stream).keep_alive(KeepAlive::default()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cache_at(version: u64) -> Arc<PubsCache> {
        Arc::new(PubsCache {
            pubs_version: version,
            count_version: version,
            ..PubsCache::default()
        })
    }

    #[tokio::test]
    async fn waits_until_behind_pod_catches_up() {
        let (tx, mut rx) = watch::channel(cache_at(49));
        let (_shut_tx, mut shut_rx) = watch::channel(false);

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let _ = tx.send(cache_at(51));
        });

        wait_until_caught_up(
            &mut rx,
            &mut shut_rx,
            Some(50),
            Duration::from_secs(1),
            |c| c.pubs_version,
        )
        .await;

        assert_eq!(rx.borrow().pubs_version, 51);
    }

    #[tokio::test]
    async fn times_out_when_redis_version_was_reset() {
        let (_tx, mut rx) = watch::channel(cache_at(3));
        let (_shut_tx, mut shut_rx) = watch::channel(false);

        wait_until_caught_up(
            &mut rx,
            &mut shut_rx,
            Some(500),
            Duration::from_millis(20),
            |c| c.pubs_version,
        )
        .await;

        // Caller sees client_version (Some(500)) != Some(3) and sends a fresh snapshot at v=3.
        assert_eq!(rx.borrow().pubs_version, 3);
    }
}
