use std::{collections::HashMap, net::SocketAddr};

use axum::{
    Form, Json,
    extract::{ConnectInfo, FromRequestParts, Path, State},
    http::{HeaderMap, StatusCode, header, request::Parts},
    response::IntoResponse,
};
use maud::{Markup, html};
use serde::{Deserialize, Serialize};
use strum::IntoEnumIterator;
use tower_cookies::{Cookie, Cookies, cookie::SameSite};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    AppState, db,
    r#pub::{Pub, Queue},
    routes::{
        count::{CHECK_BANNED_SCRIPT, RECORD_FAIL_SCRIPT, client_ip},
        pubs::pub_order_weight,
        utils::{base_templates, ids, theme_extractor::ExplicitTheme},
    },
};

pub const ADMIN_COOKIE_NAME: &str = "admin_auth";

pub struct AuthenticatedAdmin;

fn verify_admin_cookie(cookies: &Cookies, state: &AppState) -> bool {
    cookies
        .get(ADMIN_COOKIE_NAME)
        .and_then(|c| Uuid::parse_str(c.value()).ok())
        .is_some_and(|key| key == state.admin_key)
}

fn verify_admin_bearer(headers: &HeaderMap, admin_key: Uuid) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .and_then(|token| Uuid::parse_str(token.trim()).ok())
        .is_some_and(|key| key == admin_key)
}

impl FromRequestParts<AppState> for AuthenticatedAdmin {
    type Rejection = (StatusCode, &'static str);

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        if verify_admin_bearer(&parts.headers, state.admin_key) {
            return Ok(AuthenticatedAdmin);
        }

        let cookies = Cookies::from_request_parts(parts, state)
            .await
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "Failed to get cookies"))?;

        if verify_admin_cookie(&cookies, state) {
            Ok(AuthenticatedAdmin)
        } else {
            Err((StatusCode::UNAUTHORIZED, "Unauthorized"))
        }
    }
}

pub async fn admin(
    State(state): State<AppState>,
    cookies: Cookies,
    ExplicitTheme(theme): ExplicitTheme,
) -> impl IntoResponse {
    let content = if verify_admin_cookie(&cookies, &state) {
        let cache = state.pubs.borrow().clone();
        admin_content_markup(&cache.map)
    } else {
        login_markup(None)
    };

    base_templates::base(
        theme,
        html! {
            div id=(ids::ADMIN_CONTAINER) {
                (content)
            }
        },
    )
}

fn login_markup(error: Option<&str>) -> Markup {
    html! {
        div class="card bg-base-300 w-full max-w-md mx-auto" {
            div class="card-body" {
                h2 class="card-title" { "Admin Login" }
                @if let Some(err) = error {
                    div class="alert alert-error" { (err) }
                }
                form class="flex flex-col gap-2" hx-post="/admin/login" hx-target=(ids::ADMIN_CONTAINER_TARGET) {
                    label class="input w-full" {
                        span class="label" { "Password:" }
                        input class="grow" type="password" name="password" required autofocus;
                    }
                    button class="btn btn-primary w-full" type="submit" { "Login" }
                }
            }
        }
    }
}

#[derive(Deserialize, ToSchema)]
#[schema(as = AdminLoginRequest)]
pub struct LoginRequest {
    /// Admin UUID (`ADMIN_PASSWORD`).
    password: String,
}

/// Authenticate as admin with `ADMIN_PASSWORD` UUID and set the `admin_auth` cookie.
/// Returns HTML for HTMX (API clients can also use `Authorization: Bearer <uuid>` directly).
#[utoipa::path(
    post,
    path = "/admin/login",
    tag = "Admin",
    request_body(content = LoginRequest, content_type = "application/x-www-form-urlencoded"),
    responses(
        (status = 200, description = "Sets `admin_auth` cookie on valid UUID; returns admin panel or login error HTML", content_type = "text/html")
    )
)]
pub async fn login(
    State(mut state): State<AppState>,
    cookies: Cookies,
    headers: HeaderMap,
    addr: ConnectInfo<SocketAddr>,
    Form(LoginRequest { password }): Form<LoginRequest>,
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

    if Uuid::parse_str(password.trim()).is_ok_and(|key| key == state.admin_key) {
        let mut cookie = Cookie::new(ADMIN_COOKIE_NAME, state.admin_key.to_string());
        cookie.set_path("/");
        cookie.set_http_only(true);
        cookie.set_same_site(SameSite::Lax);
        cookies.add(cookie);

        let cache = state.pubs.borrow().clone();
        admin_content_markup(&cache.map)
    } else {
        let _: usize = RECORD_FAIL_SCRIPT
            .key(&ban_key)
            .invoke_async(&mut state.con)
            .await
            .unwrap_or(0);

        login_markup(Some("Invalid admin password"))
    }
}

/// Clear the `admin_auth` cookie and log out the admin session.
/// Returns HTML for HTMX (API clients may ignore the body).
#[utoipa::path(
    post,
    path = "/admin/logout",
    tag = "Admin",
    responses(
        (status = 200, description = "Clears `admin_auth` cookie and returns login HTML", content_type = "text/html")
    )
)]
pub async fn logout(cookies: Cookies) -> impl IntoResponse {
    let mut cookie = Cookie::new(ADMIN_COOKIE_NAME, "");
    cookie.set_path("/");
    cookies.remove(cookie);

    login_markup(None)
}

fn admin_content_markup(pubs: &HashMap<Uuid, Pub>) -> Markup {
    html! {
        div class="bg-base-100 border-base-300 p-6" {
            div class="flex flex-row justify-between items-center mb-2" {
                p { """
                This is where pubs are created. Only pubs marked as Active are shown on the front-facing main page.
                """ }
                button class="btn btn-sm btn-error" hx-post="/admin/logout" hx-target=(ids::ADMIN_CONTAINER_TARGET) {
                    "Logout"
                }
            }
            div class="card bg-base-300 w-full" {
                div class="card-body" {
                    h2 class="card-title" {"Create pub"}
                    form class="flex flex-col gap-1" hx-post="/pub/create" hx-target=(ids::ADMIN_PUBS_LIST_TARGET) hx-swap="append" {
                        label class="input w-full validator" {
                            span class="label" {"Name:"}
                            // TODO: Update this with the same regex as on the server
                            input class="grow" type="text" name="name" required;
                        }
                        label class="input w-full validator" {
                            span class="label" {"Capacity:"}
                            input class="grow" type="text" pattern="^[1-9]\\d*$" name="capacity" required;
                        }
                        label class="input w-full validator" {
                            span class="label" {"Color:"}
                            input class="grow" type="text" pattern="^#([a-fA-F0-9]{6}|[a-fA-F0-9]{3})$" placeholder="#F280A1" name="color" required;
                        }
                        label class="input w-full validator" {
                            span class="label" {"Count Key:"}
                            input class="grow" type="text" name="count_key" required;
                        }
                        button class="btn btn-success w-full" type="submit" { "Create" }
                    }
                }
            }

            div id=(ids::ADMIN_PUBS_LIST) class="mt-4 flex flex-col gap-2" {
                @for (key, p) in pubs.iter() {
                    (pub_markup(key, p))
                }
            }
        }
    }
}

fn pub_markup(key: &Uuid, p: &Pub) -> Markup {
    html! {
        div class="card card-sm bg-base-300 border-l-6" style={"border-color: "(p.color)} id=(ids::pub_admin_card(key)) {
            div class="card-body flex-col md:flex-row md:items-center gap-3 md:gap-2" {
                form class="flex flex-1 flex-col gap-3 md:flex-row md:gap-2" hx-post="/pub/update" {
                    div class="flex md:flex-col w-full gap-3" {
                        label class="floating-label w-full" {
                            span {"Name:"}
                            // TODO: Update this with the same regex as on the server
                            input class="input validator" placeholder="Name" type="text" name="name" required value=(p.name);
                            input type="hidden" name="key" value=(key);
                        }
                        label class="floating-label w-full" {
                            span {"Color:"}
                            input
                                class="input validator"
                                placeholder="#F280A1"
                                pattern="^#([a-fA-F0-9]{6}|[a-fA-F0-9]{3})$"
                                name="color"
                                required
                                value=(p.color);
                        }
                    }

                    div class="flex md:flex-col w-full gap-3" {
                        label class="floating-label w-full" {
                            span {"Count Key:"}
                            input class="input validator" placeholder="Count Key" name="count_key" required value=(p.count_key);
                        }
                        label class="floating-label w-full" {
                            span class="label" { "Queue" }
                            select class="select validator" placeholder="Queue length" name="queue" {
                                @for q in Queue::iter() {
                                    option value=(q) selected[q == p.queue] {(q)}
                                }
                            }
                        }
                    }

                    div class="flex md:flex-col w-full gap-3" {
                        label class="floating-label w-full" {
                            span {"Counted:"}
                            input class="input validator" placeholder="Counted" pattern="^\\d+$" name="count" required value=(p.count);
                        }
                        label class="floating-label w-full" {
                            span {"Capacity:"}
                            input class="input validator" placeholder="Capacity" pattern="^[1-9]\\d*$" name="capacity" required value=(p.capacity);
                        }
                    }

                    div class="flex flex-row md:flex-col gap-3 md:gap-1" {
                        button class="btn btn-secondary flex-1" type="submit" { "Save" }
                        button
                            class="btn btn-error flex-1"
                            type="button"
                            hx-delete={"/pub/"(key)}
                            hx-target={"#"(ids::pub_admin_card(key))}
                            hx-swap="delete"
                            hx-confirm={"Are you sure you want to delete \""(p.name)"\"?"}
                        { "Remove" }
                    }
                }

                div class="divider md:divider-horizontal divider-default my-0" {}

                form class="flex items-center justify-center" {
                    label class="label flex md:flex-col gap-2" {
                        "Active"
                        input type="hidden" name="key" value=(key);
                        input
                            type="checkbox"
                            name="active"
                            value="true"
                            checked[p.active]
                            hx-post="/pub/active"
                            hx-swap="none"
                            class="toggle toggle-lg toggle-info";
                    }
                }
            }
        }
    }
}

fn pub_admin_card_partial(key: &Uuid, p: &Pub) -> Markup {
    html! {
        hx-partial id=(ids::pub_admin_card(key)) hx-swap="outerHTML" {
            (pub_markup(key, p))
        }
    }
}

//TODO: Make sure that count_key is unique

#[derive(Deserialize, ToSchema)]
pub struct CreatePub {
    name: String,
    capacity: usize,
    /// Hex color string, like `#F280A1`.
    color: String,
    /// Secret key used by door counters to log in to `/count`.
    count_key: String,
}

/// Create a new active pub (starts with count `0` and `Short` queue).
/// Returns an HTML admin card for HTMX (API clients may ignore the body).
#[utoipa::path(
    post,
    path = "/pub/create",
    tag = "Admin",
    security(("admin_bearer" = []), ("admin_cookie" = [])),
    request_body(content = CreatePub, content_type = "application/x-www-form-urlencoded"),
    responses(
        (status = 200, description = "Pub created; returns rendered HTML card", content_type = "text/html"),
        (status = 401, description = "Missing or invalid admin credentials"),
        (status = 503, description = "Redis unavailable")
    )
)]
pub async fn create_pub(
    _: AuthenticatedAdmin,
    State(AppState { mut con, .. }): State<AppState>,
    Form(CreatePub {
        name,
        capacity,
        color,
        count_key,
    }): Form<CreatePub>,
) -> Result<Markup, StatusCode> {
    // TODO: Add some regex check here for invalid characters, like ' :"' '
    let key = Uuid::new_v4();
    let new_pub = Pub {
        name,
        color,
        count: 0,
        capacity,
        queue: Queue::Short,
        active: true,
        count_key,
    };
    db::create_pub_in_redis(&mut con, key, &new_pub)
        .await
        .map_err(|e| {
            eprintln!("Failed to create pub {key}: {e}");
            StatusCode::SERVICE_UNAVAILABLE
        })?;

    Ok(pub_markup(&key, &new_pub))
}

#[derive(Deserialize, ToSchema)]
pub struct UpdatePubForm {
    key: Uuid,
    name: String,
    capacity: usize,
    /// Hex color string, like `#F280A1`.
    color: String,
    queue: Queue,
    count: usize,
    count_key: String,
}

/// Update an existing pub's fields while preserving its `active` state.
/// Returns an HTML partial for HTMX (API clients may ignore the body).
#[utoipa::path(
    post,
    path = "/pub/update",
    tag = "Admin",
    security(("admin_bearer" = []), ("admin_cookie" = [])),
    request_body(content = UpdatePubForm, content_type = "application/x-www-form-urlencoded"),
    responses(
        (status = 200, description = "Pub updated; returns rendered HTML partial", content_type = "text/html"),
        (status = 401, description = "Missing or invalid admin credentials"),
        (status = 503, description = "Redis unavailable")
    )
)]
//TODO: make the form not update volatile fields like count and queue, and allow partial updates
pub async fn update_pub(
    _: AuthenticatedAdmin,
    State(AppState { mut con, .. }): State<AppState>,
    Form(UpdatePubForm {
        key,
        name,
        capacity,
        color,
        queue,
        count,
        count_key,
    }): Form<UpdatePubForm>,
) -> Result<Markup, StatusCode> {
    let active = db::update_pub_in_redis(
        &mut con,
        key,
        &db::PubUpdateFields {
            name: &name,
            color: &color,
            count,
            capacity,
            queue: &queue,
            count_key: &count_key,
        },
    )
    .await
    .map_err(|e| {
        eprintln!("Failed to update pub {key}: {e}");
        StatusCode::SERVICE_UNAVAILABLE
    })?;

    let updated_pub = Pub {
        name,
        color,
        count,
        capacity,
        queue,
        active,
        count_key,
    };

    Ok(pub_admin_card_partial(&key, &updated_pub))
}

#[derive(Deserialize, ToSchema)]
pub struct ToggleActive {
    key: Uuid,
    /// Whether the pub is visible on `/` and `/api/pubs` (defaults to `false` if omitted).
    #[serde(default)]
    active: bool,
}

/// Toggle whether a pub is shown on the public `/` page and `/api/pubs`.
#[utoipa::path(
    post,
    path = "/pub/active",
    tag = "Admin",
    security(("admin_bearer" = []), ("admin_cookie" = [])),
    request_body(content = ToggleActive, content_type = "application/x-www-form-urlencoded"),
    responses(
        (status = 204, description = "Pub visibility updated"),
        (status = 401, description = "Missing or invalid admin credentials"),
        (status = 503, description = "Redis unavailable")
    )
)]
pub async fn toggle_active(
    _: AuthenticatedAdmin,
    State(AppState { mut con, .. }): State<AppState>,
    Form(ToggleActive { key, active }): Form<ToggleActive>,
) -> Result<StatusCode, StatusCode> {
    db::toggle_active_in_redis(&mut con, key, active)
        .await
        .map(|_| StatusCode::NO_CONTENT)
        .map_err(|e| {
            eprintln!("Failed to toggle active for pub {key}: {e}");
            StatusCode::SERVICE_UNAVAILABLE
        })
}

/// Permanently delete a pub from Redis and broadcast its removal over SSE.
#[utoipa::path(
    delete,
    path = "/pub/{key}",
    tag = "Admin",
    security(("admin_bearer" = []), ("admin_cookie" = [])),
    params(
        ("key" = Uuid, Path, description = "Pub UUID to delete")
    ),
    responses(
        (status = 200, description = "Pub deleted (empty body so HTMX executes `hx-swap=\"delete\"`)"),
        (status = 401, description = "Missing or invalid admin credentials"),
        (status = 503, description = "Redis unavailable")
    )
)]
pub async fn delete_pub(
    _: AuthenticatedAdmin,
    State(AppState { mut con, .. }): State<AppState>,
    Path(key): Path<Uuid>,
) -> Result<StatusCode, StatusCode> {
    db::delete_pub_in_redis(&mut con, key)
        .await
        .map(|_| StatusCode::OK)
        .map_err(|e| {
            eprintln!("Failed to delete pub {key}: {e}");
            StatusCode::SERVICE_UNAVAILABLE
        })
}

#[derive(Serialize, ToSchema)]
pub struct AdminPub {
    pub id: Uuid,
    pub name: String,
    pub color: String,
    pub count: usize,
    pub capacity: usize,
    pub queue: Queue,
    pub active: bool,
    pub count_key: String,
}

fn admin_pubs(pubs: &HashMap<Uuid, Pub>) -> Vec<AdminPub> {
    let mut list = pubs
        .iter()
        .map(|(key, p)| (*key, p, pub_order_weight(p)))
        .collect::<Vec<_>>();
    list.sort_unstable_by_key(|(_, p, weight)| (!p.active, -weight));

    list.into_iter()
        .map(|(id, p, _)| AdminPub {
            id,
            name: p.name.clone(),
            color: p.color.clone(),
            count: p.count,
            capacity: p.capacity,
            queue: p.queue.clone(),
            active: p.active,
            count_key: p.count_key.clone(),
        })
        .collect()
}

/// List all pubs (both active and inactive) including their `count_key`.
#[utoipa::path(
    get,
    path = "/api/admin/pubs",
    tag = "Admin",
    security(("admin_bearer" = []), ("admin_cookie" = [])),
    responses(
        (status = 200, description = "All pubs with admin fields", body = [AdminPub]),
        (status = 401, description = "Missing or invalid admin credentials")
    )
)]
pub async fn admin_pubs_json(
    _: AuthenticatedAdmin,
    State(state): State<AppState>,
) -> Json<Vec<AdminPub>> {
    let cache = state.pubs.borrow().clone();
    Json(admin_pubs(&cache.map))
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    #[test]
    fn bearer_auth_accepts_matching_admin_uuid_only() {
        let admin_key = Uuid::new_v4();
        let mut headers = HeaderMap::new();
        assert!(!verify_admin_bearer(&headers, admin_key));

        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", Uuid::new_v4())).unwrap(),
        );
        assert!(!verify_admin_bearer(&headers, admin_key));

        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {admin_key}")).unwrap(),
        );
        assert!(verify_admin_bearer(&headers, admin_key));
    }
}
