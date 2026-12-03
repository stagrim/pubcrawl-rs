use std::convert::Infallible;

use axum::{
    extract::{Query, State},
    http::HeaderMap,
    response::{
        IntoResponse, Sse,
        sse::{Event, KeepAlive},
    },
};
use tokio::sync::broadcast::error::RecvError;

use crate::{
    AppState,
    r#pub::CountUpdates,
    routes::{
        count::{AuthenticatedPub, count_snapshot_partial},
        sse::pubs::{VersionQuery, sse_headers, wait_for_shutdown},
    },
};

/// SSE endpoint (`GET /count/updates`) streaming 200ms-coalesced partials for the
/// authenticated pub on `/count`, with full snapshot catch-up on reconnect or lag.
pub async fn count(
    AuthenticatedPub(key): AuthenticatedPub,
    Query(VersionQuery { v }): Query<VersionQuery>,
    headers: HeaderMap,
    State(AppState {
        pubs,
        count_sse_tx,
        mut shutdown_rx,
        ..
    }): State<AppState>,
) -> impl IntoResponse {
    let mut rx = count_sse_tx.subscribe();

    let client_version = headers
        .get("last-event-id")
        .and_then(|val| val.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .or(v);

    let (initial_event, mut last_sent_version) = {
        let cache = pubs.borrow().clone();
        if client_version.is_none_or(|cv| cv < cache.count_version) {
            let evt = cache.map.get(&key).map(|p| {
                Event::default()
                    .id(cache.count_version.to_string())
                    .data(count_snapshot_partial(&key, p).into_string())
            });
            (evt, cache.count_version)
        } else {
            (None, client_version.unwrap_or(0).max(cache.count_version))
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
                    if broadcast.version <= last_sent_version {
                        continue;
                    }
                    match broadcast.updates {
                        CountUpdates::Delta(deltas) => {
                            if let Some(html) = deltas.get(&key) {
                                last_sent_version = broadcast.version;
                                yield Ok(Event::default()
                                    .id(broadcast.version.to_string())
                                    .data(html.as_ref()));
                            }
                        }
                        CountUpdates::Reload => {
                            let cache = pubs.borrow().clone();
                            last_sent_version = last_sent_version.max(broadcast.version);
                            if let Some(p) = cache.map.get(&key) {
                                yield Ok(Event::default()
                                    .id(broadcast.version.to_string())
                                    .data(count_snapshot_partial(&key, p).into_string()));
                            }
                        }
                    }
                }
                Err(RecvError::Lagged(_)) => {
                    let cache = pubs.borrow().clone();
                    last_sent_version = last_sent_version.max(cache.count_version);
                    if let Some(p) = cache.map.get(&key) {
                        yield Ok(Event::default()
                            .id(cache.count_version.to_string())
                            .data(count_snapshot_partial(&key, p).into_string()));
                    }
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
