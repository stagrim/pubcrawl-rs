use std::{collections::hash_map::Iter, ops::Div};

use axum::{Json, extract::State, response::IntoResponse};
use maud::{Markup, PreEscaped, html};
use serde::Serialize;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    AppState,
    r#pub::{Pub, Queue},
    routes::utils::{base_templates, ids, theme_extractor::ExplicitTheme},
};

#[derive(Serialize, ToSchema)]
pub struct PublicPub {
    pub id: Uuid,
    pub name: String,
    pub color: String,
    pub count: usize,
    pub capacity: usize,
    pub queue: Queue,
}

fn public_pubs(pubs: Iter<Uuid, Pub>) -> Vec<PublicPub> {
    let mut active = pubs
        .filter(|(_, p)| p.active)
        .map(|(key, p)| (*key, p, pub_order_weight(p)))
        .collect::<Vec<_>>();
    active.sort_unstable_by_key(|(_, _, weight)| -weight);

    active
        .into_iter()
        .map(|(id, p, _)| PublicPub {
            id,
            name: p.name.clone(),
            color: p.color.clone(),
            count: p.count,
            capacity: p.capacity,
            queue: p.queue.clone(),
        })
        .collect()
}

/// List all active pubs sorted by occupancy ratio (same data shown on `/`).
#[utoipa::path(
    get,
    path = "/api/pubs",
    tag = "Pubs",
    responses(
        (status = 200, description = "Active pubs sorted by occupancy", body = [PublicPub])
    )
)]
pub async fn pubs_json(State(state): State<AppState>) -> Json<Vec<PublicPub>> {
    let cache = state.pubs.borrow().clone();
    Json(public_pubs(cache.map.iter()))
}

pub async fn pubs(
    State(state): State<AppState>,
    ExplicitTheme(theme): ExplicitTheme,
) -> impl IntoResponse {
    let cache = state.pubs.borrow().clone();
    let version = cache.pubs_version;
    let rendered_pubs = &cache.rendered_pubs;

    base_templates::base(
        theme,
        html! {
            div id=(ids::PUBS_LIST) hx-sse:connect={"/pub-updates?v="(version)} {
                (PreEscaped(rendered_pubs.as_ref()))
            }
        },
    )
}

pub fn pubs_markup(pubs: Iter<Uuid, Pub>) -> Markup {
    let mut pubs = pubs
        .filter(|(_, p)| p.active)
        .map(|(key, p)| (key, p, pub_order_weight(p)))
        .collect::<Vec<_>>();
    pubs.sort_unstable_by_key(|(_, _, weight)| -weight);

    html! {
        @for (key, p, weight) in pubs {
            (pub_markup(key, p, weight))
        }
    }
}

pub fn pub_order_weight(p: &Pub) -> isize {
    (p.count as f32 / p.capacity as f32 * 1_000_000.0) as isize
}

pub fn pub_markup(key: &Uuid, p: &Pub, weight: isize) -> Markup {
    html! {
        div
            class={
                "card m-1 border-l-6 shadow border-[color-mix(in_oklab,currentColor_15%,transparent)] "
                (if is_black_text(&p.color) {"text-black"} else {"text-white"})
            }
            style={"background-color:"(p.color)}
            data-id=(key)
            id=(ids::pub_card(key))
        {
            (pub_weight_input(key, weight))
            div class="card-body" {
                div class="card-header flex flex-row justify-between" {
                    h2 class="card-title text-xl" {
                        (&p.name)
                    }
                    div class="flex flex-col" {
                        p class="text-2xl font-bold" {
                            (pub_count_span(key, p.count))"/"(p.capacity)
                        }
                    }
                }
                div class="flex flex-row items-center gap-2" {
                    (pub_queue(key, &p.queue))
                    div class="flex-grow-1" {
                        (pub_progress_bar(key, p.count, p.capacity))
                    }
                }
            }
        }
    }
}

fn pub_weight_input(key: &Uuid, weight: isize) -> Markup {
    html! {
        input type="hidden" name="item" value=(weight) id=(ids::pub_weight(key));
    }
}

fn pub_count_span(key: &Uuid, count: usize) -> Markup {
    html! {
        span id=(ids::pub_count(key)) { (count) }
    }
}

fn pub_queue(key: &Uuid, queue: &Queue) -> Markup {
    html! {
        div id=(ids::pub_queue(key)) class="flex flex-row items-center" {
            span class="text-nowrap whitespace-pre" { "Queue: "(queue) }
            @let bg_color = match queue {
                Queue::Short => "--color-success",
                Queue::Medium => "--color-warning",
                Queue::Long => "--color-error",
            };
            span class="status-shadow m-1 rounded-4xl p-1 shadow-lg" style={"background-color: var("(bg_color)");"} {}
        }
    }
}

fn pub_progress_bar(key: &Uuid, count: usize, capacity: usize) -> Markup {
    html! {
        div class="rs-progress h-3" id=(ids::pub_progress(key)) role="progressbar" aria-valuemin=(count) aria-valuemax=(capacity) aria-valuenow="0" aria-labelledby="pblabel" {
            div id=(ids::pub_progress_inner(key)) class="rs-progress-bar" style={"width:"((count as f32).div(capacity as f32) * 100f32)"%"} {}
        }
    }
}

pub fn pubs_list_partial(rendered_pubs: &str) -> Markup {
    html! {
        hx-partial id=(ids::PUBS_LIST) {
            (PreEscaped(rendered_pubs))
        }
    }
}

pub fn pub_append_partial(key: &Uuid, p: &Pub) -> Markup {
    html! {
        hx-partial id=(ids::PUBS_LIST) hx-swap="append" {
            (pub_markup(key, p, pub_order_weight(p)))
        }
    }
}

pub fn pub_card_replace_partial(key: &Uuid, p: &Pub) -> Markup {
    html! {
        hx-partial id=(ids::pub_card(key)) hx-swap="outerHTML" {
            (pub_markup(key, p, pub_order_weight(p)))
        }
    }
}

pub fn pub_card_delete_partial(key: &Uuid) -> Markup {
    html! {
        hx-partial id=(ids::pub_card(key)) hx-swap="delete" {}
    }
}

pub fn pub_count_partial(key: &Uuid, count: usize, capacity: usize, weight: isize) -> Markup {
    html! {
        hx-partial id=(ids::pub_weight(key)) hx-swap="outerHTML" {
            (pub_weight_input(key, weight))
        }
        hx-partial id=(ids::pub_count(key)) hx-swap="textContent" {
            (count)
        }
        hx-partial id=(ids::pub_progress(key)) hx-swap="outerHTML" {
            (pub_progress_bar(key, count, capacity))
        }
    }
}

pub fn pub_queue_partial(key: &Uuid, queue: &Queue) -> Markup {
    html! {
        hx-partial id=(ids::pub_queue(key)) hx-swap="outerHTML" {
            (pub_queue(key, queue))
        }
    }
}

fn is_black_text(color: &str) -> bool {
    let hex = color.strip_prefix('#').unwrap_or(color);
    let (r, g, b) = match hex.len() {
        3 => (
            u32::from_str_radix(&hex[0..1], 16).unwrap_or(0) * 17,
            u32::from_str_radix(&hex[1..2], 16).unwrap_or(0) * 17,
            u32::from_str_radix(&hex[2..3], 16).unwrap_or(0) * 17,
        ),
        6 => (
            u32::from_str_radix(&hex[0..2], 16).unwrap_or(0),
            u32::from_str_radix(&hex[2..4], 16).unwrap_or(0),
            u32::from_str_radix(&hex[4..6], 16).unwrap_or(0),
        ),
        _ => return false,
    };

    (r * 299 + g * 587 + b * 114) > 125_000
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn public_pubs_filters_inactive_sorts_by_occupancy_and_omits_count_key() {
        let low_id = Uuid::new_v4();
        let high_id = Uuid::new_v4();
        let hidden_id = Uuid::new_v4();

        let map = HashMap::from([
            (
                low_id,
                Pub {
                    name: "Quiet Pub".into(),
                    color: "#112233".into(),
                    count: 10,
                    capacity: 100,
                    queue: Queue::Short,
                    active: true,
                    count_key: "secret-low".into(),
                },
            ),
            (
                high_id,
                Pub {
                    name: "Busy Pub".into(),
                    color: "#ff0000".into(),
                    count: 80,
                    capacity: 100,
                    queue: Queue::Long,
                    active: true,
                    count_key: "secret-high".into(),
                },
            ),
            (
                hidden_id,
                Pub {
                    name: "Hidden Pub".into(),
                    color: "#000000".into(),
                    count: 99,
                    capacity: 100,
                    queue: Queue::Medium,
                    active: false,
                    count_key: "secret-hidden".into(),
                },
            ),
        ]);

        let list = public_pubs(map.iter());
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].id, high_id);
        assert_eq!(list[1].id, low_id);

        let json = serde_json::to_string(&list).unwrap();
        assert!(!json.contains("count_key"));
        assert!(!json.contains("secret-"));
        assert!(!json.contains("Hidden Pub"));
    }
}
