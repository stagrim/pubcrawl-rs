use std::convert::Infallible;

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

use crate::{AppState, routes::pubs::pubs_list_partial};

const X_ACCEL_BUFFERING: HeaderName = HeaderName::from_static("x-accel-buffering");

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

/// Resolves when server shutdown begins so open SSE connections close cleanly on `SIGTERM`.
pub(crate) async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    if *shutdown_rx.borrow() {
        return;
    }
    let _ = shutdown_rx.wait_for(|v| *v).await;
}

/// SSE endpoint (`GET /pub-updates`) streaming 1s-coalesced HTML partials to `/` viewers.
/// Sends a full catch-up snapshot if the client is behind or lags past the broadcast buffer.
pub async fn pub_updates(
    State(AppState {
        pubs,
        pubs_sse_tx,
        mut shutdown_rx,
        ..
    }): State<AppState>,
    Query(VersionQuery { v }): Query<VersionQuery>,
    headers: HeaderMap,
) -> impl IntoResponse {
    // Subscribe before reading the snapshot so we cannot miss any flush in between.
    let mut rx = pubs_sse_tx.subscribe();

    let client_version = headers
        .get("last-event-id")
        .and_then(|val| val.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .or(v);

    let (initial_event, mut last_sent_version) = {
        let cache = pubs.borrow().clone();
        if client_version.is_none_or(|cv| cv < cache.pubs_version) {
            let evt = Event::default()
                .id(cache.pubs_version.to_string())
                .data(pubs_list_partial(cache.rendered_pubs.as_ref()).into_string());
            (Some(evt), cache.pubs_version)
        } else {
            (None, client_version.unwrap_or(0).max(cache.pubs_version))
        }
    };

    let stream = async_stream::stream! {
        if let Some(evt) = initial_event {
            yield Ok::<Event, Infallible>(evt);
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
