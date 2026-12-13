use utoipa::{
    Modify, OpenApi,
    openapi::security::{ApiKey, ApiKeyValue, HttpAuthScheme, HttpBuilder, SecurityScheme},
};

use crate::routes::{admin, count, health, pubs, sse};

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Pubcrawl API",
        version = env!("CARGO_PKG_VERSION"),
        description = "HTTP API for Pubcrawl. Includes JSON endpoints under `/api/` as well as the form/HTMX mutation endpoints (which return HTML fragments or empty responses that non-HTMX clients can ignore)."
    ),
    paths(
        pubs::pubs_json,
        sse::pubs::pub_updates,
        count::login,
        count::logout,
        count::increase,
        count::set_queue,
        sse::count::count,
        admin::admin_pubs_json,
        admin::login,
        admin::logout,
        admin::create_pub,
        admin::update_pub,
        admin::toggle_active,
        admin::delete_pub,
        health::healthz,
        health::readyz,
    ),
    modifiers(&SecurityAddon),
    tags(
        (name = "Pubs", description = "Public read and live update endpoints"),
        (name = "Counter", description = "Door counter authentication and occupancy/queue updates"),
        (name = "Admin", description = "Admin pub management (Bearer token or admin_auth cookie)"),
        (name = "Health", description = "Kubernetes liveness and readiness probes"),
    )
)]
pub struct ApiDoc;

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "admin_bearer",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .description(Some("Admin UUID (`ADMIN_PASSWORD`)"))
                    .build(),
            ),
        );
        components.add_security_scheme(
            "admin_cookie",
            SecurityScheme::ApiKey(ApiKey::Cookie(ApiKeyValue::new(admin::ADMIN_COOKIE_NAME))),
        );
        components.add_security_scheme(
            "count_cookie",
            SecurityScheme::ApiKey(ApiKey::Cookie(ApiKeyValue::new(count::COUNT_COOKIE_NAME))),
        );
    }
}
