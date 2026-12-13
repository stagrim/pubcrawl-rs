use std::{env, sync::Arc, time::Duration};

#[cfg(not(debug_assertions))]
use axum::http::{HeaderValue, header};
use axum::{
    Router,
    routing::{delete, get, post},
};
use dotenvy::dotenv;
use listenfd::ListenFd;
#[cfg(debug_assertions)]
use notify::Watcher;
use redis::{
    Client,
    aio::{ConnectionManager, ConnectionManagerConfig},
};
use tokio::{
    net::TcpListener,
    sync::{broadcast, watch},
};
use tower_cookies::CookieManagerLayer;
use tower_http::services::ServeDir;
#[cfg(not(debug_assertions))]
use tower_http::{compression::CompressionLayer, set_header::SetResponseHeaderLayer};
#[cfg(debug_assertions)]
use tower_livereload::LiveReloadLayer;
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;
use uuid::Uuid;

use crate::{
    db::FlushConfig,
    r#pub::{CountBroadcast, PubsBroadcast, PubsCache, SyncStatus},
    routes::health::ReadyConfig,
};

mod db;
mod r#pub;
mod routes;

#[cfg(debug_assertions)]
fn not_htmx_predicate<T>(req: &axum::extract::Request<T>) -> bool {
    !req.headers().contains_key("hx-request")
}

#[derive(Clone)]
struct AppState {
    con: ConnectionManager,
    pubs: watch::Receiver<Arc<PubsCache>>,
    pubs_sse_tx: broadcast::Sender<PubsBroadcast>,
    count_sse_tx: broadcast::Sender<CountBroadcast>,
    sync_status: watch::Receiver<SyncStatus>,
    ready_config: ReadyConfig,
    shutdown_rx: watch::Receiver<bool>,
    admin_key: Uuid,
}

fn env_u64(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

async fn shutdown_signal(shutdown_tx: watch::Sender<bool>) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    println!("Shutdown signal received, closing SSE streams and draining connections...");
    let _ = shutdown_tx.send(true);
}

#[tokio::main]
async fn main() {
    let _ = dotenv();

    let port = env::var("PORT").unwrap_or_else(|_| "3000".into());
    let host = env::var("HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let redis_url =
        env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6388/?protocol=resp3".into());

    let pubs_flush_ms = env_u64("PUBS_FLUSH_INTERVAL_MS", 1_000).max(50);
    let count_flush_ms = env_u64("COUNT_FLUSH_INTERVAL_MS", 200).max(50);
    let flush_config = FlushConfig {
        pubs_interval: Duration::from_millis(pubs_flush_ms),
        count_interval: Duration::from_millis(count_flush_ms),
    };

    let ready_config = ReadyConfig {
        max_version_lag: env_u64("READY_MAX_VERSION_LAG", 500),
        max_stall: Duration::from_millis(env_u64("READY_MAX_STALL_MS", 2_000)),
        max_poll_age: Duration::from_millis(env_u64("READY_MAX_POLL_AGE_MS", 5_000)),
        max_flush_delay: flush_config.pubs_interval.saturating_mul(3) + Duration::from_secs(1),
    };

    let admin_key = env::var("ADMIN_PASSWORD")
        .or_else(|_| env::var("ADMIN_KEY"))
        .map(|s| {
            Uuid::parse_str(s.trim()).expect("ADMIN_PASSWORD / ADMIN_KEY must be a valid UUID")
        })
        .unwrap_or_else(|_| {
            #[cfg(debug_assertions)]
            {
                let key = Uuid::new_v4();
                println!("ADMIN_PASSWORD not set, generated debug admin key: {key}");
                key
            }
            #[cfg(not(debug_assertions))]
            panic!("ADMIN_PASSWORD environment variable must be set to a valid UUID");
        });

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(shutdown_signal(shutdown_tx));

    println!("Connecting to Redis ({redis_url})");
    let redis_client = Client::open(redis_url).expect("Invalid REDIS_URL");

    let config = ConnectionManagerConfig::new()
        .set_max_delay(2_000)
        .set_connection_timeout(Duration::from_secs(3))
        .set_response_timeout(Duration::from_secs(3));

    let con = loop {
        match ConnectionManager::new_with_config(redis_client.clone(), config.clone()).await {
            Ok(con) => break con,
            Err(e) => {
                eprintln!("Initial Redis connection failed: {e}; retrying in 1s...");
                let mut rx = shutdown_rx.clone();
                tokio::select! {
                    biased;
                    _ = rx.wait_for(|v| *v) => return,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        }
    };

    let (pubs_watch_tx, pubs_watch_rx) = watch::channel(Arc::new(PubsCache::default()));
    let (sync_status_tx, sync_status_rx) = watch::channel(SyncStatus::default());
    let (pubs_sse_tx, _) = broadcast::channel(128);
    let (count_sse_tx, _) = broadcast::channel(256);

    db::start_background_sync(
        redis_client,
        pubs_watch_tx,
        pubs_sse_tx.clone(),
        count_sse_tx.clone(),
        sync_status_tx,
        flush_config,
        shutdown_rx.clone(),
    );

    let state = AppState {
        con,
        pubs: pubs_watch_rx,
        pubs_sse_tx,
        count_sse_tx,
        sync_status: sync_status_rx,
        ready_config,
        shutdown_rx: shutdown_rx.clone(),
        admin_key,
    };

    #[cfg(not(debug_assertions))]
    let static_service = tower::ServiceBuilder::new()
        .layer(SetResponseHeaderLayer::if_not_present(
            header::CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=31536000, immutable"),
        ))
        .service(
            ServeDir::new("./static")
                .precompressed_br()
                .precompressed_zstd()
                .precompressed_gzip(),
        );

    #[cfg(debug_assertions)]
    let static_service = ServeDir::new("./static");

    let html_routes = Router::new()
        .route("/", get(routes::pubs::pubs))
        .route("/admin", get(routes::admin::admin))
        .route("/count", get(routes::count::count));

    // TODO: Create a etag system for html routes?
    let app = Router::new()
        .merge(html_routes)
        .merge(
            SwaggerUi::new("/swagger-ui")
                .url("/api-docs/openapi.json", routes::docs::ApiDoc::openapi()),
        )
        .route("/api/pubs", get(routes::pubs::pubs_json))
        .route("/api/admin/pubs", get(routes::admin::admin_pubs_json))
        .route("/healthz", get(routes::health::healthz))
        .route("/readyz", get(routes::health::readyz))
        .route("/admin/login", post(routes::admin::login))
        .route("/admin/logout", post(routes::admin::logout))
        .route("/count/login", post(routes::count::login))
        .route("/count/logout", post(routes::count::logout))
        .route("/count/updates", get(routes::sse::count::count))
        .nest(
            "/pub",
            Router::new()
                .route("/create", post(routes::admin::create_pub))
                .route("/update", post(routes::admin::update_pub))
                .route("/active", post(routes::admin::toggle_active))
                .route("/{key}", delete(routes::admin::delete_pub))
                .route("/increase", post(routes::count::increase))
                .route("/set_queue", post(routes::count::set_queue)),
        )
        .route("/pub-updates", get(routes::sse::pubs::pub_updates))
        .nest_service("/static", static_service)
        .with_state(state)
        .layer(CookieManagerLayer::new());

    #[cfg(debug_assertions)]
    let livereload = LiveReloadLayer::new();
    #[cfg(debug_assertions)]
    let reloader = livereload.reloader();
    #[cfg(debug_assertions)]
    let app = app.layer(livereload.request_predicate(not_htmx_predicate));

    #[cfg(not(debug_assertions))]
    let app = app.layer(CompressionLayer::new().compress_when(
        |status: axum::http::StatusCode,
         _version: axum::http::Version,
         headers: &axum::http::HeaderMap,
         _extensions: &axum::http::Extensions| {
            status.is_success()
                && headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .map(|ct| !ct.starts_with("text/event-stream"))
                    .unwrap_or(true)
        },
    ));

    let mut listenfd = ListenFd::from_env();
    let listener = match listenfd.take_tcp_listener(0).unwrap() {
        // if we are given a tcp listener on listen fd 0, we use that one
        Some(listener) => {
            listener.set_nonblocking(true).unwrap();
            TcpListener::from_std(listener).unwrap()
        }
        // otherwise fall back to local listening
        None => TcpListener::bind(format!("{host}:{port}")).await.unwrap(),
    };

    #[cfg(debug_assertions)]
    let mut _watcher = {
        let css_path = std::path::PathBuf::from("static/css/style.min.css");
        let mut last_css = std::fs::read(&css_path).unwrap_or_default();
        let mut watcher =
            notify::recommended_watcher(move |res: Result<notify::Event, notify::Error>| {
                if let Ok(event) = res
                    && matches!(
                        event.kind,
                        notify::EventKind::Modify(_)
                            | notify::EventKind::Create(_)
                            | notify::EventKind::Access(notify::event::AccessKind::Close(
                                notify::event::AccessMode::Write
                            ))
                    )
                    && let Ok(new_css) = std::fs::read(&css_path)
                    && !new_css.is_empty()
                    && new_css != last_css
                {
                    last_css = new_css;
                    reloader.reload();
                }
            })
            .unwrap();
        watcher
            .watch(
                std::path::Path::new("static/css"),
                notify::RecursiveMode::NonRecursive,
            )
            .unwrap();
        watcher
    };

    println!("listening on {}", listener.local_addr().unwrap());
    let mut server_shutdown_rx = shutdown_rx;
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        let _ = server_shutdown_rx.wait_for(|v| *v).await;
    })
    .await
    .unwrap();
}
