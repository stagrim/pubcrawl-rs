use std::{collections::HashMap, sync::Arc, time::Instant};

use redis_derive::{FromRedisValue, ToRedisArgs};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumIter};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, FromRedisValue, ToRedisArgs, Clone, PartialEq, Eq)]
pub struct Pub {
    pub color: String,
    pub count: usize,
    pub capacity: usize,
    pub queue: Queue,
    pub active: bool,
    pub name: String,
    //TODO: Probably use Uuid instead for better security
    pub count_key: String,
}

#[derive(
    Debug,
    Serialize,
    Deserialize,
    FromRedisValue,
    ToRedisArgs,
    Clone,
    EnumIter,
    Display,
    PartialEq,
    Eq,
    ToSchema,
)]
pub enum Queue {
    Short,
    Medium,
    Long,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum PubChange {
    Count(Uuid, usize),
    NewPub(Uuid, Pub),
    Queue(Uuid, Queue),
    UpdateEntirePub(Uuid, Pub),
    Active(Uuid, bool),
    DeletePub(Uuid),
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PubEvent {
    pub version: u64,
    pub change: PubChange,
}

/// Coalesced `/` broadcast payload emitted on the 1s flush tick (`pubs_sse_tx`).
#[derive(Clone, Debug)]
pub struct PubsBroadcast {
    pub version: u64,
    pub pubs_html: Arc<str>,
}

/// Per-pub pre-rendered HTML deltas (or full reload signal) for `/count/updates`.
#[derive(Clone, Debug)]
pub enum CountUpdates {
    Delta(Arc<HashMap<Uuid, Arc<str>>>),
    Reload,
}

/// Coalesced `/count` broadcast payload emitted on the 200ms flush tick (`count_sse_tx`).
#[derive(Clone, Debug)]
pub struct CountBroadcast {
    pub version: u64,
    pub updates: CountUpdates,
}

/// Lock-free in-memory snapshot shared via `watch::Receiver<Arc<PubsCache>>`.
/// Tracks `pubs_version` (matching `rendered_pubs`) and `count_version` (matching `map`)
/// separately because `/` and `/count` flush on different intervals.
#[derive(Clone, Debug)]
pub struct PubsCache {
    pub pubs_version: u64,
    pub count_version: u64,
    pub map: Arc<HashMap<Uuid, Pub>>,
    pub rendered_pubs: Arc<str>,
}

impl Default for PubsCache {
    fn default() -> Self {
        Self {
            pubs_version: 0,
            count_version: 0,
            map: Arc::new(HashMap::new()),
            rendered_pubs: Arc::from(""),
        }
    }
}

/// Live health/progress metrics published by `redis_stream_reader_task` and read by `/readyz`.
#[derive(Clone, Debug)]
pub struct SyncStatus {
    pub initialized: bool,
    pub connected: bool,
    pub ingested_version: u64,
    pub last_stream_id: String,
    pub last_poll_at: Instant,
    pub last_progress_at: Instant,
}

impl Default for SyncStatus {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            initialized: false,
            connected: false,
            ingested_version: 0,
            last_stream_id: "0-0".to_string(),
            last_poll_at: now,
            last_progress_at: now,
        }
    }
}
