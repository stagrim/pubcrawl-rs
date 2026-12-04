use std::fmt;

use maud::Render;
use uuid::Uuid;

pub const PUBS_LIST: &str = "pubs-list";

pub const COUNT_CONTAINER: &str = "count-container";
pub const COUNT_CONTAINER_TARGET: &str = "#count-container";
pub const COUNT_CARD: &str = "count-card";
pub const COUNT_TITLE: &str = "count-title";
pub const COUNT_CONN_TEXT: &str = "count-conn-text";
pub const COUNT_ALERT: &str = "count-alert";
pub const COUNT_ALERT_MSG: &str = "count-alert-msg";
pub const COUNT_RETRY_BTN: &str = "count-retry-btn";
pub const COUNT_COOLDOWN: &str = "count-cooldown";
pub const COUNT_RING: &str = "count-ring";
pub const COUNT_DELTA: &str = "count-delta";
pub const COUNT_VALUE: &str = "count-value";
pub const COUNT_CAPACITY: &str = "count-capacity";
pub const COUNT_QUEUE: &str = "count-queue";

pub const ADMIN_CONTAINER: &str = "admin-container";
pub const ADMIN_CONTAINER_TARGET: &str = "#admin-container";
pub const ADMIN_PUBS_LIST: &str = "admin-pubs-list";
pub const ADMIN_PUBS_LIST_TARGET: &str = "#admin-pubs-list";

#[derive(Clone, Copy)]
pub struct PubId<'a>(&'static str, &'a Uuid);

impl fmt::Display for PubId<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "pub-{}-{}", self.1, self.0)
    }
}

impl Render for PubId<'_> {
    fn render_to(&self, buffer: &mut String) {
        use fmt::Write;
        let _ = write!(buffer, "{self}");
    }
}

pub fn pub_card(key: &Uuid) -> PubId<'_> {
    PubId("card", key)
}

pub fn pub_weight(key: &Uuid) -> PubId<'_> {
    PubId("weight", key)
}

pub fn pub_count(key: &Uuid) -> PubId<'_> {
    PubId("count", key)
}

pub fn pub_queue(key: &Uuid) -> PubId<'_> {
    PubId("queue", key)
}

pub fn pub_progress(key: &Uuid) -> PubId<'_> {
    PubId("progress", key)
}

pub fn pub_progress_inner(key: &Uuid) -> PubId<'_> {
    PubId("progress-inner", key)
}

pub fn pub_admin_card(key: &Uuid) -> PubId<'_> {
    PubId("admin-card", key)
}
