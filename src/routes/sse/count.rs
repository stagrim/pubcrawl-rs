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
        sse::pubs::{
            AHEAD_CLIENT_WAIT, VersionQuery, extract_client_version, sse_headers,
            wait_for_shutdown, wait_until_caught_up,
        },
    },
};

/// SSE endpoint (`GET /count/updates`) streaming 200ms-coalesced partials for the
/// authenticated pub on `/count`, with full snapshot catch-up on reconnect or lag.
#[utoipa::path(
    get,
    path = "/count/updates",
    tag = "Counter",
    security(("count_cookie" = [])),
    params(
        ("v" = Option<u64>, Query, description = "Client's last known pub_version (overridden by `Last-Event-ID` header on reconnect)")
    ),
    responses(
        (status = 200, description = "Server-Sent Events stream of coalesced HTML partials for the authenticated pub", content_type = "text/event-stream"),
        (status = 401, description = "Missing or invalid `count_auth` cookie")
    )
)]
pub async fn count(
    AuthenticatedPub(key): AuthenticatedPub,
    Query(VersionQuery { v }): Query<VersionQuery>,
    headers: HeaderMap,
    State(AppState {
        mut pubs,
        count_sse_tx,
        mut shutdown_rx,
        ..
    }): State<AppState>,
) -> impl IntoResponse {
    let client_version = extract_client_version(&headers, v);

    let stream = async_stream::stream! {
        wait_until_caught_up(
            &mut pubs,
            &mut shutdown_rx,
            client_version,
            AHEAD_CLIENT_WAIT,
            |c| c.count_version,
        )
        .await;
        if *shutdown_rx.borrow() {
            return;
        }

        // Subscribe before reading the snapshot so we cannot miss any flush in between.
        let mut rx = count_sse_tx.subscribe();
        let cache = pubs.borrow().clone();
        let mut last_sent_version = cache.count_version;

        if client_version != Some(cache.count_version)
            && let Some(p) = cache.map.get(&key)
        {
            yield Ok::<Event, Infallible>(
                Event::default()
                    .id(cache.count_version.to_string())
                    .data(count_snapshot_partial(&key, p).into_string()),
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
