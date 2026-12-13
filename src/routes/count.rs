use std::{net::SocketAddr, sync::LazyLock};

use axum::{
    Form,
    extract::{ConnectInfo, FromRequestParts, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, request::Parts},
    response::IntoResponse,
};
use maud::{Markup, html};
use serde::Deserialize;
use strum::IntoEnumIterator;
use tower_cookies::{Cookie, Cookies, cookie::SameSite};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    AppState, db,
    r#pub::{Pub, Queue},
    routes::utils::{base_templates, ids, theme_extractor::ExplicitTheme},
};

pub const COUNT_COOKIE_NAME: &str = "count_auth";

pub struct AuthenticatedPub(pub Uuid);

fn verify_cookie(cookies: &Cookies, state: &AppState) -> Option<Uuid> {
    let cookie = cookies.get(COUNT_COOKIE_NAME)?;
    let (uuid_str, count_key) = cookie.value().split_once(':')?;
    let key = Uuid::parse_str(uuid_str).ok()?;

    let cache = state.pubs.borrow();
    let p = cache.map.get(&key)?;
    if p.count_key == count_key {
        Some(key)
    } else {
        None
    }
}

impl FromRequestParts<AppState> for AuthenticatedPub {
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let cookies = Cookies::from_request_parts(parts, state)
            .await
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Failed to get cookies"))?;

        verify_cookie(&cookies, state)
            .map(AuthenticatedPub)
            .ok_or((StatusCode::UNAUTHORIZED, "Unauthorized"))
    }
}

pub async fn count(
    State(state): State<AppState>,
    cookies: Cookies,
    ExplicitTheme(theme): ExplicitTheme,
) -> impl IntoResponse {
    let authed_key = verify_cookie(&cookies, &state);
    let cache = state.pubs.borrow().clone();

    let content = if let Some(key) = authed_key
        && let Some(p) = cache.map.get(&key)
    {
        count_card_markup(&key, p, cache.count_version)
    } else {
        login_markup(None)
    };

    base_templates::base(
        theme,
        html! {
            div id=(ids::COUNT_CONTAINER) {
                (content)
            }
            script src="/static/js/count.js?v=1" defer {}
        },
    )
}

fn login_markup(error: Option<&str>) -> Markup {
    html! {
        div class="card bg-base-300 w-full max-w-md mx-auto" {
            div class="card-body" {
                h2 class="card-title" { "Counter Login" }
                @if let Some(err) = error {
                    div class="alert alert-error" { (err) }
                }
                form class="flex flex-col gap-2" hx-post="/count/login" hx-target=(ids::COUNT_CONTAINER_TARGET) {
                    label class="input w-full" {
                        span class="label" { "Count Key:" }
                        input class="grow" type="password" name="count_key" required autofocus;
                    }
                    button class="btn btn-primary w-full" type="submit" { "Login" }
                }
            }
        }
    }
}

#[derive(Deserialize, ToSchema)]
#[schema(as = CountLoginRequest)]
pub struct LoginRequest {
    count_key: String,
}

pub(crate) static CHECK_BANNED_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
local attempts = tonumber(redis.call("GET", KEYS[1]) or "0")
return attempts
"#,
    )
});

pub(crate) static RECORD_FAIL_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
local attempts = redis.call("INCR", KEYS[1])
if attempts == 1 then
    redis.call("EXPIRE", KEYS[1], 300)
end
return attempts
"#,
    )
});

pub(crate) fn client_ip(headers: &HeaderMap, ConnectInfo(addr): ConnectInfo<SocketAddr>) -> String {
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().to_string())
        .or_else(|| {
            headers
                .get("x-real-ip")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
        })
        .unwrap_or_else(|| addr.ip().to_string())
}

/// Authenticate as a pub counter using a pub's `count_key` and set the `count_auth` cookie.
/// Returns HTML for HTMX (API clients may ignore the body).
#[utoipa::path(
    post,
    path = "/count/login",
    tag = "Counter",
    request_body(content = LoginRequest, content_type = "application/x-www-form-urlencoded"),
    responses(
        (status = 200, description = "Sets `count_auth` cookie on valid key; returns HTML card or login error", content_type = "text/html")
    )
)]
pub async fn login(
    State(mut state): State<AppState>,
    cookies: Cookies,
    headers: HeaderMap,
    addr: ConnectInfo<SocketAddr>,
    Form(LoginRequest { count_key }): Form<LoginRequest>,
) -> impl IntoResponse {
    let ip = client_ip(&headers, addr);
    let ban_key = format!("login_attempts:{ip}");

    let attempts: usize = CHECK_BANNED_SCRIPT
        .key(&ban_key)
        .invoke_async(&mut state.con)
        .await
        .unwrap_or(0);

    if attempts >= 5 {
        return login_markup(Some("Too many failed attempts. Try again in 5 minutes."));
    }

    let found = {
        let cache = state.pubs.borrow();
        cache
            .map
            .iter()
            .find(|(_, p)| p.count_key == count_key)
            .map(|(k, p)| (*k, p.clone(), cache.count_version))
    };

    if let Some((key, p, version)) = found {
        let mut cookie = Cookie::new(COUNT_COOKIE_NAME, format!("{key}:{count_key}"));
        cookie.set_path("/");
        cookie.set_http_only(true);
        cookie.set_same_site(SameSite::Lax);
        cookies.add(cookie);

        count_card_markup(&key, &p, version)
    } else {
        let _: usize = RECORD_FAIL_SCRIPT
            .key(&ban_key)
            .invoke_async(&mut state.con)
            .await
            .unwrap_or(0);

        login_markup(Some("Invalid count key"))
    }
}

/// Clear the `count_auth` cookie and log out the counter session.
/// Returns HTML for HTMX (API clients may ignore the body).
#[utoipa::path(
    post,
    path = "/count/logout",
    tag = "Counter",
    responses(
        (status = 200, description = "Clears `count_auth` cookie and returns login HTML", content_type = "text/html")
    )
)]
pub async fn logout(cookies: Cookies) -> impl IntoResponse {
    let mut cookie = Cookie::new(COUNT_COOKIE_NAME, "");
    cookie.set_path("/");
    cookies.remove(cookie);

    login_markup(None)
}

fn count_card_markup(key: &Uuid, p: &Pub, version: u64) -> Markup {
    html! {
        div
            id=(ids::COUNT_CARD)
            data-version=(version)
            data-conn="live"
            class="card bg-base-300 border-t-6"
            style={"border-color:"(p.color)";"}
            hx-sse:connect={"/count/updates?v="(version)}
        {
            div class="card-body gap-4" {
                div class="flex flex-row justify-between items-center gap-2" {
                    div class="flex flex-row items-center gap-2 flex-wrap" {
                        h1 class="card-title" {
                            span id=(ids::COUNT_TITLE) class="text-xl font-bold" { (p.name) }
                        }
                        span class="badge badge-sm count-conn-badge gap-1.5 font-semibold" {
                            span class="count-conn-dot" {}
                            span id=(ids::COUNT_CONN_TEXT) { "Live" }
                        }
                    }
                    button class="btn btn-sm btn-error" hx-post="/count/logout" hx-target=(ids::COUNT_CONTAINER_TARGET) {
                        "Logout"
                    }
                }

                div id=(ids::COUNT_ALERT) class="alert alert-error hidden flex-row items-center justify-between gap-2 py-2 text-sm font-semibold" role="alert" {
                    span id=(ids::COUNT_ALERT_MSG) {}
                    button id=(ids::COUNT_RETRY_BTN) type="button" class="btn btn-xs btn-neutral hidden" { "Retry" }
                }

                div class="flex flex-col items-center gap-4" {
                    div class="flex w-full flex-col gap-4 md:flex-row md:items-stretch" {
                        div class="count-stats-box stats min-w-0 w-full flex-1 bg-white shadow transition-opacity dark:bg-black" {
                            div class="stat place-items-center content-center gap-4 text-center" {
                                span class="stat-title sm:text-xl" { "Occupancy" }
                                span class="stat-value tabular-nums" {
                                    span id=(ids::COUNT_VALUE) class="font-extrabold text-5xl sm:text-6xl xl:text-7xl" { (p.count) }
                                    span class="text-gray-400" {
                                        " / "
                                        span id=(ids::COUNT_CAPACITY) { (p.capacity) }
                                    }
                                }
                                div
                                    id=(ids::COUNT_COOLDOWN)
                                    data-state="idle"
                                    class="count-cooldown-slot relative mt-1 flex h-14 w-14 shrink-0 items-center justify-center sm:h-16 sm:w-16"
                                    aria-live="polite"
                                    aria-hidden="true"
                                {
                                    svg class="h-full w-full -rotate-90" viewBox="0 0 56 56" {
                                        circle class="cooldown-ring-track" cx="28" cy="28" r="24" {}
                                        circle id=(ids::COUNT_RING) class="cooldown-ring" cx="28" cy="28" r="24" {}
                                    }
                                    span id=(ids::COUNT_DELTA) class="count-delta-label absolute text-base font-extrabold tabular-nums sm:text-lg" {}
                                }
                            }
                        }
                        div class="join join-vertical w-full md:w-44 md:shrink-0 lg:w-52 xl:w-64" {
                            button
                                type="button"
                                data-count-delta="1"
                                aria-label="Increase occupancy"
                                class="join-item btn btn-xl btn-success h-24 w-full text-5xl transition-transform sm:h-28 sm:text-6xl md:h-auto md:min-h-28 md:flex-1"
                            { "+" }
                            button
                                type="button"
                                data-count-delta="-1"
                                aria-label="Decrease occupancy"
                                class="join-item btn btn-xl btn-error h-24 w-full text-5xl transition-transform sm:h-28 sm:text-6xl md:h-auto md:min-h-28 md:flex-1"
                            { "-" }
                        }
                    }

                    div class="join join-vertical items-center" {
                        span class="text-md m-2 font-bold" { "Queue Status" }
                        form hx-trigger="change" hx-post="/pub/set_queue" hx-swap="none" {
                            div class="tabs tabs-box" id=(ids::COUNT_QUEUE) {
                                (queue_markup(key, &p.queue))
                            }
                        }
                    }
                }
            }
        }
    }
}

pub fn queue_markup(_key: &Uuid, queue: &Queue) -> Markup {
    html! {
        @for q in Queue::iter() {
            @let bg_color = match q {
                Queue::Short => "--color-success",
                Queue::Medium => "--color-warning",
                Queue::Long => "--color-error",
            };
            input class="tab transition-colors" style={"--tab-bg:var("(bg_color)");"} type="radio" name="queue" value=(q) aria-label=(q) checked[&q == queue];
        }
    }
}

pub fn count_snapshot_partial(key: &Uuid, p: &Pub) -> Markup {
    html! {
        hx-partial id=(ids::COUNT_TITLE) hx-swap="textContent" { (&p.name) }
        hx-partial id=(ids::COUNT_VALUE) hx-swap="textContent" { (p.count) }
        hx-partial id=(ids::COUNT_CAPACITY) hx-swap="textContent" { (p.capacity) }
        hx-partial id=(ids::COUNT_QUEUE) { (queue_markup(key, &p.queue)) }
    }
}

pub fn count_value_partial(count: usize) -> Markup {
    html! {
        hx-partial id=(ids::COUNT_VALUE) hx-swap="textContent" { (count) }
    }
}

pub fn count_queue_partial(key: &Uuid, queue: &Queue) -> Markup {
    html! {
        hx-partial id=(ids::COUNT_QUEUE) { (queue_markup(key, queue)) }
    }
}

pub fn count_value_and_queue_partial(key: &Uuid, count: usize, queue: &Queue) -> Markup {
    html! {
        hx-partial id=(ids::COUNT_VALUE) hx-swap="textContent" { (count) }
        hx-partial id=(ids::COUNT_QUEUE) { (queue_markup(key, queue)) }
    }
}

#[derive(Deserialize, ToSchema)]
pub struct IncreaseRequest {
    /// Amount to add or subtract (defaults to `1`; result is clamped at `0`).
    delta: Option<isize>,
}

const X_PUB_VERSION: HeaderName = HeaderName::from_static("x-pub-version");

/// Adjust the authenticated pub's occupancy count by `delta` (clamped at 0).
#[utoipa::path(
    post,
    path = "/pub/increase",
    tag = "Counter",
    security(("count_cookie" = [])),
    request_body(content = IncreaseRequest, content_type = "application/x-www-form-urlencoded"),
    responses(
        (status = 204, description = "Count updated", headers(("X-Pub-Version" = u64, description = "Global Redis pub_version committed for this change"))),
        (status = 401, description = "Missing or invalid `count_auth` cookie"),
        (status = 503, description = "Redis unavailable")
    )
)]
pub async fn increase(
    AuthenticatedPub(key): AuthenticatedPub,
    State(AppState { mut con, .. }): State<AppState>,
    Form(IncreaseRequest { delta }): Form<IncreaseRequest>,
) -> Result<(StatusCode, HeaderMap), StatusCode> {
    let delta = delta.unwrap_or(1);
    let (_new_count, version) = db::increase_count_in_redis(&mut con, key, delta)
        .await
        .map_err(|e| {
            eprintln!("Failed to increase pub {key} count: {e}");
            StatusCode::SERVICE_UNAVAILABLE
        })?;

    let mut headers = HeaderMap::new();
    if let Ok(val) = HeaderValue::from_str(&version.to_string()) {
        headers.insert(X_PUB_VERSION, val);
    }
    Ok((StatusCode::NO_CONTENT, headers))
}

#[derive(Deserialize, ToSchema)]
pub struct QueueRequest {
    queue: Queue,
}

/// Set the authenticated pub's queue status (`Short`, `Medium`, or `Long`).
#[utoipa::path(
    post,
    path = "/pub/set_queue",
    tag = "Counter",
    security(("count_cookie" = [])),
    request_body(content = QueueRequest, content_type = "application/x-www-form-urlencoded"),
    responses(
        (status = 204, description = "Queue updated"),
        (status = 401, description = "Missing or invalid `count_auth` cookie"),
        (status = 503, description = "Redis unavailable")
    )
)]
pub async fn set_queue(
    AuthenticatedPub(key): AuthenticatedPub,
    State(AppState { mut con, .. }): State<AppState>,
    Form(QueueRequest { queue }): Form<QueueRequest>,
) -> Result<StatusCode, StatusCode> {
    db::set_queue_in_redis(&mut con, key, &queue)
        .await
        .map(|_| StatusCode::NO_CONTENT)
        .map_err(|e| {
            eprintln!("Failed to set pub {key} queue: {e}");
            StatusCode::SERVICE_UNAVAILABLE
        })
}
