//! Redis persistence and background replica synchronization.
//!
//! Write helpers execute atomic Lua scripts that mutate `pub:{id}`, bump `pub_version`,
//! and append to the `pub_events` Redis Stream. In the background, two cooperating tasks
//! keep this replica in sync without blocking HTTP handlers:
//! 1. [`redis_stream_reader_task`] drains `pub_events` on a dedicated connection.
//! 2. [`flush_task`] coalesces changes into `PubsCache` and SSE broadcasts on dual
//!    intervals (200ms for `/count`, 1000ms for `/`).

use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

use redis::{
    AsyncCommands, AsyncConnectionConfig, Client, RedisResult,
    aio::{ConnectionManager, MultiplexedConnection},
    streams::{StreamReadOptions, StreamReadReply},
};
use tokio::sync::{broadcast, mpsc, watch};
use uuid::Uuid;

use crate::{
    r#pub::{
        CountBroadcast, CountUpdates, Pub, PubChange, PubEvent, PubsBroadcast, PubsCache, Queue,
        SyncStatus,
    },
    routes::{
        count::{
            count_queue_partial, count_snapshot_partial, count_value_and_queue_partial,
            count_value_partial,
        },
        pubs::{
            pub_append_partial, pub_card_delete_partial, pub_card_replace_partial,
            pub_count_partial, pub_order_weight, pub_queue_partial, pubs_list_partial, pubs_markup,
        },
    },
};

pub const STREAM_KEY: &str = "pub_events";
pub const VERSION_KEY: &str = "pub_version";
const STREAM_MAXLEN: usize = 10_000;
const STREAM_READ_COUNT: usize = 512;
const STREAM_BLOCK_MS: usize = 1_000;
const IDLE_VERSION_CHECK_INTERVAL: Duration = Duration::from_secs(3);

/// Intervals controlling how often buffered changes are rendered and broadcast to SSE clients.
#[derive(Clone, Copy, Debug)]
pub struct FlushConfig {
    pub pubs_interval: Duration,
    pub count_interval: Duration,
}

fn lua_script(template: &str) -> redis::Script {
    redis::Script::new(&template.replace("__MAXLEN__", &STREAM_MAXLEN.to_string()))
}

static UPDATE_PUB_COUNT_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    lua_script(
        r#"
if redis.call("EXISTS", KEYS[1]) == 0 then
    return redis.error_reply("ERR pub not found")
end

local delta = tonumber(ARGV[1])
if not delta or delta ~= math.floor(delta) then
    return redis.error_reply("delta must be an integer")
end

local current = tonumber(redis.call("HGET", KEYS[1], "count") or "0")

-- Clamp negative deltas so occupancy never drops below zero (supports batched deltas).
if current + delta < 0 then
    delta = -current
end

if delta == 0 then
    local v = tonumber(redis.call("GET", "pub_version") or "0")
    return { current, v }
end

local new_count = redis.call("HINCRBY", KEYS[1], "count", delta)
local v = redis.call("INCR", "pub_version")
local payload = cjson.encode({ version = v, change = { Count = { ARGV[2], new_count } } })
redis.call("XADD", "pub_events", "MAXLEN", "~", __MAXLEN__, "*", "payload", payload)
return { new_count, v }
"#,
    )
});

static SET_QUEUE_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    lua_script(
        r#"
if redis.call("EXISTS", KEYS[1]) == 0 then
    return redis.error_reply("ERR pub not found")
end
redis.call("HSET", KEYS[1], "queue", ARGV[1])
local v = redis.call("INCR", "pub_version")
local payload = cjson.encode({ version = v, change = { Queue = { ARGV[2], ARGV[1] } } })
redis.call("XADD", "pub_events", "MAXLEN", "~", __MAXLEN__, "*", "payload", payload)
return v
"#,
    )
});

static CREATE_PUB_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    lua_script(
        r#"
local active = (ARGV[7] == "1")
redis.call("HSET", KEYS[1],
    "name", ARGV[2],
    "color", ARGV[3],
    "count", ARGV[4],
    "capacity", ARGV[5],
    "queue", ARGV[6],
    "active", ARGV[7],
    "count_key", ARGV[8]
)
local v = redis.call("INCR", "pub_version")
local payload = cjson.encode({
    version = v,
    change = {
        NewPub = {
            ARGV[1],
            {
                color = ARGV[3],
                count = tonumber(ARGV[4]),
                capacity = tonumber(ARGV[5]),
                queue = ARGV[6],
                active = active,
                name = ARGV[2],
                count_key = ARGV[8]
            }
        }
    }
})
redis.call("XADD", "pub_events", "MAXLEN", "~", __MAXLEN__, "*", "payload", payload)
return v
"#,
    )
});

static UPDATE_ENTIRE_PUB_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    lua_script(
        r#"
if redis.call("EXISTS", KEYS[1]) == 0 then
    return redis.error_reply("ERR pub not found")
end
local active_raw = redis.call("HGET", KEYS[1], "active")
local active = (active_raw == false) or (active_raw == "1") or (active_raw == "true")
redis.call("HSET", KEYS[1],
    "name", ARGV[2],
    "color", ARGV[3],
    "count", ARGV[4],
    "capacity", ARGV[5],
    "queue", ARGV[6],
    "count_key", ARGV[7],
    "active", active and "1" or "0"
)
local v = redis.call("INCR", "pub_version")
local payload = cjson.encode({
    version = v,
    change = {
        UpdateEntirePub = {
            ARGV[1],
            {
                color = ARGV[3],
                count = tonumber(ARGV[4]),
                capacity = tonumber(ARGV[5]),
                queue = ARGV[6],
                active = active,
                name = ARGV[2],
                count_key = ARGV[7]
            }
        }
    }
})
redis.call("XADD", "pub_events", "MAXLEN", "~", __MAXLEN__, "*", "payload", payload)
return active and 1 or 0
"#,
    )
});

static TOGGLE_ACTIVE_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    lua_script(
        r#"
if redis.call("EXISTS", KEYS[1]) == 0 then
    return redis.error_reply("ERR pub not found")
end
local active = (ARGV[1] == "1")
redis.call("HSET", KEYS[1], "active", ARGV[1])
local v = redis.call("INCR", "pub_version")
local payload = cjson.encode({ version = v, change = { Active = { ARGV[2], active } } })
redis.call("XADD", "pub_events", "MAXLEN", "~", __MAXLEN__, "*", "payload", payload)
return v
"#,
    )
});

static DELETE_PUB_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    lua_script(
        r#"
if redis.call("DEL", KEYS[1]) == 0 then
    return 0
end
local v = redis.call("INCR", "pub_version")
local payload = cjson.encode({ version = v, change = { DeletePub = ARGV[1] } })
redis.call("XADD", "pub_events", "MAXLEN", "~", __MAXLEN__, "*", "payload", payload)
return v
"#,
    )
});

static FETCH_ALL_PUBS_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
local version = tonumber(redis.call("GET", "pub_version") or "0")
local latest = redis.call("XREVRANGE", "pub_events", "+", "-", "COUNT", 1)
local last_stream_id = "0-0"
if #latest > 0 then
    last_stream_id = latest[1][1]
end

local keys = {}
local cursor = "0"
repeat
    local res = redis.call("SCAN", cursor, "MATCH", "pub:*", "COUNT", 100)
    cursor = res[1]
    for _, key in ipairs(res[2]) do
        table.insert(keys, key)
    end
until cursor == "0"

local pubs = {}
for i, key in ipairs(keys) do
    pubs[i] = redis.call("HGETALL", key)
end

return { version, last_stream_id, keys, pubs }
"#,
    )
});

/// Atomically adjusts a pub's count (clamped at 0), increments `pub_version`, appends
/// a `Count` event to `pub_events`, and returns `(new_count, pub_version)`.
/// Called by `POST /pub/increase`.
pub async fn increase_count_in_redis(
    con: &mut ConnectionManager,
    key: Uuid,
    delta: isize,
) -> RedisResult<(usize, u64)> {
    UPDATE_PUB_COUNT_SCRIPT
        .key(format!("pub:{key}"))
        .arg(delta)
        .arg(key.to_string())
        .invoke_async(con)
        .await
}

/// Atomically updates a pub's queue status and appends a `Queue` event to `pub_events`.
/// Called by `POST /pub/set_queue`.
pub async fn set_queue_in_redis(
    con: &mut ConnectionManager,
    key: Uuid,
    queue: &Queue,
) -> RedisResult<u64> {
    SET_QUEUE_SCRIPT
        .key(format!("pub:{key}"))
        .arg(queue.to_string())
        .arg(key.to_string())
        .invoke_async(con)
        .await
}

/// Atomically creates a new pub hash and appends a `NewPub` event to `pub_events`.
/// Called by `POST /pub/create`.
pub async fn create_pub_in_redis(
    con: &mut ConnectionManager,
    key: Uuid,
    p: &Pub,
) -> RedisResult<u64> {
    CREATE_PUB_SCRIPT
        .key(format!("pub:{key}"))
        .arg(key.to_string())
        .arg(&p.name)
        .arg(&p.color)
        .arg(p.count)
        .arg(p.capacity)
        .arg(p.queue.to_string())
        .arg(if p.active { "1" } else { "0" })
        .arg(&p.count_key)
        .invoke_async(con)
        .await
}

/// Admin-editable fields passed to [`update_pub_in_redis`].
pub struct PubUpdateFields<'a> {
    pub name: &'a str,
    pub color: &'a str,
    pub count: usize,
    pub capacity: usize,
    pub queue: &'a Queue,
    pub count_key: &'a str,
}

/// Atomically updates an existing pub while preserving its authoritative `active` flag from
/// Redis, appends an `UpdateEntirePub` event, and returns the preserved `active` state.
/// Called by `POST /pub/update`.
pub async fn update_pub_in_redis(
    con: &mut ConnectionManager,
    key: Uuid,
    fields: &PubUpdateFields<'_>,
) -> RedisResult<bool> {
    UPDATE_ENTIRE_PUB_SCRIPT
        .key(format!("pub:{key}"))
        .arg(key.to_string())
        .arg(fields.name)
        .arg(fields.color)
        .arg(fields.count)
        .arg(fields.capacity)
        .arg(fields.queue.to_string())
        .arg(fields.count_key)
        .invoke_async(con)
        .await
}

/// Atomically toggles a pub's visibility on `/` and appends an `Active` event to `pub_events`.
/// Called by `POST /pub/active`.
pub async fn toggle_active_in_redis(
    con: &mut ConnectionManager,
    key: Uuid,
    active: bool,
) -> RedisResult<u64> {
    TOGGLE_ACTIVE_SCRIPT
        .key(format!("pub:{key}"))
        .arg(if active { "1" } else { "0" })
        .arg(key.to_string())
        .invoke_async(con)
        .await
}

/// Atomically deletes a pub hash from Redis and appends a `DeletePub` event to `pub_events`.
/// Returns `0` if the pub did not exist. Called by `DELETE /pub/{key}`.
pub async fn delete_pub_in_redis(con: &mut ConnectionManager, key: Uuid) -> RedisResult<u64> {
    DELETE_PUB_SCRIPT
        .key(format!("pub:{key}"))
        .arg(key.to_string())
        .invoke_async(con)
        .await
}

/// Reads the current global `pub_version` counter from Redis. Used by `/readyz` to measure
/// replica sync lag.
pub async fn get_redis_version(con: &mut ConnectionManager) -> RedisResult<u64> {
    let val: Option<u64> = con.get(VERSION_KEY).await?;
    Ok(val.unwrap_or(0))
}

/// Messages sent from [`redis_stream_reader_task`] to [`flush_task`].
enum SyncSignal {
    /// Full authoritative state loaded on startup, reconnect gap, or idle version drift.
    Snapshot {
        version: u64,
        map: HashMap<Uuid, Pub>,
    },
    /// Contiguous batch of stream events applied incrementally in memory.
    Events(Vec<PubEvent>),
}

/// Spawns the two background sync tasks ([`redis_stream_reader_task`] and [`flush_task`])
/// wired together via a bounded `mpsc` channel. Called once during server startup in `main`.
pub fn start_background_sync(
    redis_client: Client,
    pubs_watch_tx: watch::Sender<Arc<PubsCache>>,
    pubs_sse_tx: broadcast::Sender<PubsBroadcast>,
    count_sse_tx: broadcast::Sender<CountBroadcast>,
    sync_status_tx: watch::Sender<SyncStatus>,
    flush_config: FlushConfig,
    shutdown_rx: watch::Receiver<bool>,
) {
    let (signal_tx, signal_rx) = mpsc::channel::<SyncSignal>(256);

    tokio::spawn(redis_stream_reader_task(
        redis_client,
        signal_tx,
        sync_status_tx,
        shutdown_rx.clone(),
    ));

    tokio::spawn(flush_task(
        signal_rx,
        pubs_watch_tx,
        pubs_sse_tx,
        count_sse_tx,
        flush_config,
        shutdown_rx,
    ));
}

/// Resolves once the process-wide shutdown signal (`SIGINT`/`SIGTERM`) has fired.
async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    if *shutdown_rx.borrow() {
        return;
    }
    let _ = shutdown_rx.wait_for(|v| *v).await;
}

/// Opens a dedicated Redis connection for blocking `XREAD` calls so stream reads never
/// contend with or block HTTP write handlers.
async fn connect_reader(redis_client: &Client) -> RedisResult<MultiplexedConnection> {
    let config = AsyncConnectionConfig::new()
        .set_connection_timeout(Duration::from_secs(3))
        .set_response_timeout(Duration::from_secs(5));
    redis_client
        .get_multiplexed_async_connection_with_config(&config)
        .await
}

/// Executes `FETCH_ALL_PUBS_SCRIPT` to atomically load all `pub:*` hashes alongside the
/// matching `pub_version` and latest `pub_events` stream ID cursor.
async fn fetch_all_pubs(
    con: &mut MultiplexedConnection,
) -> RedisResult<(u64, String, HashMap<Uuid, Pub>)> {
    let (version, last_stream_id, keys, pubs_vec): (u64, String, Vec<String>, Vec<Pub>) =
        FETCH_ALL_PUBS_SCRIPT.invoke_async(con).await?;

    let map = keys
        .into_iter()
        .zip(pubs_vec)
        .filter_map(|(key, p)| {
            let uuid = Uuid::from_str(key.trim_start_matches("pub:")).ok()?;
            Some((uuid, p))
        })
        .collect();

    Ok((version, last_stream_id, map))
}

struct ReaderState {
    initialized: bool,
    ingested_version: u64,
    last_stream_id: String,
    last_idle_version_check: Instant,
}

enum ResyncOutcome {
    Ok,
    ChannelClosed,
    RedisErr(redis::RedisError),
}

/// Fetches a full authoritative snapshot from Redis, updates reader cursor state,
/// forwards [`SyncSignal::Snapshot`] to [`flush_task`], and refreshes [`SyncStatus`].
async fn resync_snapshot(
    con: &mut MultiplexedConnection,
    state: &mut ReaderState,
    signal_tx: &mpsc::Sender<SyncSignal>,
    sync_status_tx: &watch::Sender<SyncStatus>,
) -> ResyncOutcome {
    let (version, stream_id, map) = match fetch_all_pubs(con).await {
        Ok(res) => res,
        Err(e) => {
            sync_status_tx.send_modify(|s| s.connected = false);
            return ResyncOutcome::RedisErr(e);
        }
    };

    let now = Instant::now();
    state.initialized = true;
    state.ingested_version = version;
    state.last_stream_id = stream_id.clone();
    state.last_idle_version_check = now;

    if signal_tx
        .send(SyncSignal::Snapshot { version, map })
        .await
        .is_err()
    {
        return ResyncOutcome::ChannelClosed;
    }

    sync_status_tx.send_modify(|s| {
        s.initialized = true;
        s.connected = true;
        s.ingested_version = version;
        s.last_stream_id = stream_id;
        s.last_poll_at = now;
        s.last_progress_at = now;
    });

    ResyncOutcome::Ok
}

/// Stage 1 of background sync: owns a dedicated Redis connection, loads the initial snapshot,
/// continuously drains `pub_events` via `XREAD BLOCK`, recovers from disconnects/version gaps/
/// idle drift, and updates [`SyncStatus`] for `/readyz`.
async fn redis_stream_reader_task(
    redis_client: Client,
    signal_tx: mpsc::Sender<SyncSignal>,
    sync_status_tx: watch::Sender<SyncStatus>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut state = ReaderState {
        initialized: false,
        ingested_version: 0,
        last_stream_id: "0-0".to_string(),
        last_idle_version_check: Instant::now(),
    };
    let mut reconnect_backoff = Duration::from_millis(250);

    let read_options = StreamReadOptions::default()
        .count(STREAM_READ_COUNT)
        .block(STREAM_BLOCK_MS);

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let mut con = match connect_reader(&redis_client).await {
            Ok(con) => {
                reconnect_backoff = Duration::from_millis(250);
                con
            }
            Err(e) => {
                eprintln!("Redis stream reader failed to connect: {e}");
                sync_status_tx.send_modify(|s| s.connected = false);
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut shutdown_rx) => break,
                    _ = tokio::time::sleep(reconnect_backoff) => {}
                }
                reconnect_backoff = (reconnect_backoff * 2).min(Duration::from_secs(2));
                continue;
            }
        };

        // Ensure we have an initial snapshot, or verify continuity after a reconnect.
        let need_snapshot = if !state.initialized {
            true
        } else {
            match con.get::<_, Option<u64>>(VERSION_KEY).await {
                Ok(redis_v) => {
                    let redis_v = redis_v.unwrap_or(0);
                    // If Redis was reset/restarted or fell behind our cursor, resync completely.
                    // If Redis is far ahead of our stream buffer, reload snapshot directly.
                    redis_v < state.ingested_version
                        || redis_v.saturating_sub(state.ingested_version) > STREAM_MAXLEN as u64
                }
                Err(e) => {
                    eprintln!("Redis version check on reconnect failed: {e}");
                    sync_status_tx.send_modify(|s| s.connected = false);
                    continue;
                }
            }
        };

        if need_snapshot {
            match resync_snapshot(&mut con, &mut state, &signal_tx, &sync_status_tx).await {
                ResyncOutcome::Ok => {}
                ResyncOutcome::ChannelClosed => break,
                ResyncOutcome::RedisErr(e) => {
                    eprintln!("Failed to fetch pubs snapshot: {e}");
                    tokio::select! {
                        biased;
                        _ = wait_for_shutdown(&mut shutdown_rx) => break,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                    continue;
                }
            }
        } else {
            let now = Instant::now();
            sync_status_tx.send_modify(|s| {
                s.connected = true;
                s.last_poll_at = now;
            });
        }

        // Main stream read loop on this connection
        loop {
            let stream_keys = [STREAM_KEY];
            let stream_ids = [state.last_stream_id.as_str()];
            let xread_result = tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown_rx) => return,
                res = con.xread_options::<_, _, Option<StreamReadReply>>(
                    &stream_keys,
                    &stream_ids,
                    &read_options,
                ) => res,
            };

            match xread_result {
                Ok(Some(reply)) => {
                    let mut batch = Vec::new();
                    let mut gap_detected = false;

                    for stream_key in reply.keys {
                        for entry in stream_key.ids {
                            let entry_id = entry.id.clone();
                            let Some(payload) = entry.get::<String>("payload") else {
                                eprintln!(
                                    "Stream entry {entry_id} missing payload field, resyncing"
                                );
                                gap_detected = true;
                                break;
                            };

                            match serde_json::from_str::<PubEvent>(&payload) {
                                Ok(event) => {
                                    if event.version != state.ingested_version + 1 {
                                        eprintln!(
                                            "Stream version discontinuity (local={}, got={}), triggering snapshot resync",
                                            state.ingested_version, event.version
                                        );
                                        gap_detected = true;
                                        break;
                                    }
                                    state.ingested_version = event.version;
                                    state.last_stream_id = entry_id;
                                    batch.push(event);
                                }
                                Err(e) => {
                                    eprintln!("Failed to deserialize stream entry {entry_id}: {e}");
                                    gap_detected = true;
                                    break;
                                }
                            }
                        }
                        if gap_detected {
                            break;
                        }
                    }

                    if gap_detected {
                        match resync_snapshot(&mut con, &mut state, &signal_tx, &sync_status_tx)
                            .await
                        {
                            ResyncOutcome::Ok => {}
                            ResyncOutcome::ChannelClosed => return,
                            ResyncOutcome::RedisErr(e) => {
                                eprintln!("Failed snapshot resync after stream gap: {e}");
                                break;
                            }
                        }
                    } else if !batch.is_empty() {
                        let now = Instant::now();
                        if signal_tx.send(SyncSignal::Events(batch)).await.is_err() {
                            return;
                        }
                        let stream_id_copy = state.last_stream_id.clone();
                        let ingested_version = state.ingested_version;
                        sync_status_tx.send_modify(|s| {
                            s.connected = true;
                            s.ingested_version = ingested_version;
                            s.last_stream_id = stream_id_copy;
                            s.last_poll_at = now;
                            s.last_progress_at = now;
                        });
                    }
                }
                Ok(None) => {
                    // XREAD block timed out (idle) — update heartbeat and periodically verify version.
                    let now = Instant::now();
                    sync_status_tx.send_modify(|s| {
                        s.connected = true;
                        s.last_poll_at = now;
                    });

                    if now.duration_since(state.last_idle_version_check)
                        >= IDLE_VERSION_CHECK_INTERVAL
                    {
                        state.last_idle_version_check = now;
                        match con.get::<_, Option<u64>>(VERSION_KEY).await {
                            Ok(redis_v) => {
                                let redis_v = redis_v.unwrap_or(0);
                                if redis_v != state.ingested_version {
                                    eprintln!(
                                        "Idle version drift detected (local={}, redis={redis_v}), resyncing",
                                        state.ingested_version
                                    );
                                    match resync_snapshot(
                                        &mut con,
                                        &mut state,
                                        &signal_tx,
                                        &sync_status_tx,
                                    )
                                    .await
                                    {
                                        ResyncOutcome::Ok => {}
                                        ResyncOutcome::ChannelClosed => return,
                                        ResyncOutcome::RedisErr(e) => {
                                            eprintln!("Idle resync failed: {e}");
                                            break;
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                eprintln!("Idle version check failed: {e}");
                                sync_status_tx.send_modify(|s| s.connected = false);
                                break;
                            }
                        }
                    }
                }
                Err(e) => {
                    eprintln!("Redis XREAD failed: {e}");
                    sync_status_tx.send_modify(|s| s.connected = false);
                    break;
                }
            }
        }
    }
}

/// Stage 2 of background sync: applies incoming stream events in memory and flushes coalesced
/// snapshots/partials on separate ticks (`count_interval` for `/count`, `pubs_interval` for `/`).
/// Keeping timers here prevents flush ticks from cancelling in-flight `XREAD` calls.
async fn flush_task(
    mut signal_rx: mpsc::Receiver<SyncSignal>,
    pubs_watch_tx: watch::Sender<Arc<PubsCache>>,
    pubs_sse_tx: broadcast::Sender<PubsBroadcast>,
    count_sse_tx: broadcast::Sender<CountBroadcast>,
    flush_config: FlushConfig,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut current_map: HashMap<Uuid, Pub> = HashMap::new();
    let mut current_version: u64 = 0;

    let mut last_pubs_map: HashMap<Uuid, Pub> = HashMap::new();
    let mut last_count_map: Arc<HashMap<Uuid, Pub>> = Arc::new(HashMap::new());
    let mut last_pubs_version: u64 = 0;
    let mut last_count_version: u64 = 0;
    let mut last_rendered_pubs: Arc<str> = Arc::from("");

    let mut pubs_dirty: HashSet<Uuid> = HashSet::new();
    let mut count_dirty: HashSet<Uuid> = HashSet::new();

    let mut count_interval = tokio::time::interval(flush_config.count_interval);
    count_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut pubs_interval = tokio::time::interval(flush_config.pubs_interval);
    pubs_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown_rx) => break,
            maybe_signal = signal_rx.recv() => {
                let Some(signal) = maybe_signal else {
                    break;
                };
                match signal {
                    SyncSignal::Snapshot { version, map } => {
                        let shared_map = Arc::new(map);
                        current_map = (*shared_map).clone();
                        last_pubs_map = (*shared_map).clone();
                        last_count_map = shared_map;
                        current_version = version;
                        last_pubs_version = version;
                        last_count_version = version;
                        pubs_dirty.clear();
                        count_dirty.clear();

                        last_rendered_pubs = pubs_markup(current_map.iter()).into_string().into();

                        let _ = pubs_watch_tx.send(Arc::new(PubsCache {
                            pubs_version: last_pubs_version,
                            count_version: last_count_version,
                            map: Arc::clone(&last_count_map),
                            rendered_pubs: last_rendered_pubs.clone(),
                        }));

                        let pubs_html: Arc<str> =
                            pubs_list_partial(last_rendered_pubs.as_ref()).into_string().into();
                        let _ = pubs_sse_tx.send(PubsBroadcast { version, pubs_html });
                        let _ = count_sse_tx.send(CountBroadcast {
                            version,
                            updates: CountUpdates::Reload,
                        });
                    }
                    SyncSignal::Events(events) => {
                        for event in events {
                            apply_event(
                                &mut current_map,
                                event.change,
                                &mut pubs_dirty,
                                &mut count_dirty,
                            );
                            current_version = event.version;
                        }
                    }
                }
            }
            _ = count_interval.tick() => {
                if count_dirty.is_empty() {
                    continue;
                }

                let deltas =
                    build_count_coalesced_partials(&last_count_map, &current_map, &count_dirty);

                let map_changed = count_dirty
                    .iter()
                    .any(|key| last_count_map.get(key) != current_map.get(key));
                if map_changed {
                    let map = Arc::make_mut(&mut last_count_map);
                    for key in count_dirty.drain() {
                        if let Some(p) = current_map.get(&key) {
                            map.insert(key, p.clone());
                        } else {
                            map.remove(&key);
                        }
                    }
                } else {
                    count_dirty.clear();
                }

                last_count_version = current_version;
                let _ = pubs_watch_tx.send(Arc::new(PubsCache {
                    pubs_version: last_pubs_version,
                    count_version: last_count_version,
                    map: Arc::clone(&last_count_map),
                    rendered_pubs: last_rendered_pubs.clone(),
                }));

                if !deltas.is_empty() {
                    let _ = count_sse_tx.send(CountBroadcast {
                        version: last_count_version,
                        updates: CountUpdates::Delta(Arc::new(deltas)),
                    });
                }
            }
            _ = pubs_interval.tick() => {
                if pubs_dirty.is_empty() {
                    continue;
                }

                let snippet: Arc<str> =
                    build_pubs_coalesced_partial(&last_pubs_map, &current_map, &pubs_dirty).into();
                for key in pubs_dirty.drain() {
                    if let Some(p) = current_map.get(&key) {
                        last_pubs_map.insert(key, p.clone());
                    } else {
                        last_pubs_map.remove(&key);
                    }
                }

                last_pubs_version = current_version;
                if !snippet.is_empty() {
                    last_rendered_pubs = pubs_markup(current_map.iter()).into_string().into();
                }

                let _ = pubs_watch_tx.send(Arc::new(PubsCache {
                    pubs_version: last_pubs_version,
                    count_version: last_count_version,
                    map: Arc::clone(&last_count_map),
                    rendered_pubs: last_rendered_pubs.clone(),
                }));

                if !snippet.is_empty() {
                    let _ = pubs_sse_tx.send(PubsBroadcast {
                        version: last_pubs_version,
                        pubs_html: snippet,
                    });
                }
            }
        }
    }
}

/// Mutates the in-memory `current_map` for a single stream event and marks the affected pub
/// dirty for both the `/count` and `/` flush ticks.
fn apply_event(
    map: &mut HashMap<Uuid, Pub>,
    change: PubChange,
    pubs_dirty: &mut HashSet<Uuid>,
    count_dirty: &mut HashSet<Uuid>,
) {
    match change {
        PubChange::Count(key, count) => {
            if let Some(p) = map.get_mut(&key) {
                p.count = count;
                pubs_dirty.insert(key);
                count_dirty.insert(key);
            }
        }
        PubChange::Queue(key, queue) => {
            if let Some(p) = map.get_mut(&key) {
                p.queue = queue;
                pubs_dirty.insert(key);
                count_dirty.insert(key);
            }
        }
        PubChange::NewPub(key, p) | PubChange::UpdateEntirePub(key, p) => {
            map.insert(key, p);
            pubs_dirty.insert(key);
            count_dirty.insert(key);
        }
        PubChange::Active(key, active) => {
            if let Some(p) = map.get_mut(&key) {
                p.active = active;
                pubs_dirty.insert(key);
                count_dirty.insert(key);
            }
        }
        PubChange::DeletePub(key) => {
            if map.remove(&key).is_some() {
                pubs_dirty.insert(key);
                count_dirty.insert(key);
            }
        }
    }
}

/// Diffs the last flushed `/` state (`prev_map`) against `curr_map` for `dirty` pubs and
/// builds a single concatenated `hx-partial` HTML string for `/pub-updates` SSE clients.
/// Automatically collapses bursts, skips inactive pubs, and avoids duplicate card appends.
pub(crate) fn build_pubs_coalesced_partial(
    prev_map: &HashMap<Uuid, Pub>,
    curr_map: &HashMap<Uuid, Pub>,
    dirty: &HashSet<Uuid>,
) -> String {
    let mut out = String::new();
    for key in dirty {
        let prev = prev_map.get(key);
        let curr = curr_map.get(key);

        let was_visible = prev.is_some_and(|p| p.active);
        let is_visible = curr.is_some_and(|p| p.active);

        match (was_visible, is_visible) {
            (false, false) => {}
            (false, true) => {
                if let Some(p) = curr {
                    out.push_str(&pub_append_partial(key, p).into_string());
                }
            }
            (true, false) => {
                out.push_str(&pub_card_delete_partial(key).into_string());
            }
            (true, true) => {
                let (Some(prev), Some(curr)) = (prev, curr) else {
                    continue;
                };
                if prev.name != curr.name
                    || prev.color != curr.color
                    || prev.capacity != curr.capacity
                {
                    out.push_str(&pub_card_replace_partial(key, curr).into_string());
                } else {
                    if prev.count != curr.count {
                        let weight = pub_order_weight(curr);
                        out.push_str(
                            &pub_count_partial(key, curr.count, curr.capacity, weight)
                                .into_string(),
                        );
                    }
                    if prev.queue != curr.queue {
                        out.push_str(&pub_queue_partial(key, &curr.queue).into_string());
                    }
                }
            }
        }
    }
    out
}

/// Diffs the last flushed `/count` state (`prev_map`) against `curr_map` for `dirty` pubs and
/// pre-renders one coalesced `hx-partial` snippet per changed pub for `/count/updates` SSE.
pub(crate) fn build_count_coalesced_partials(
    prev_map: &HashMap<Uuid, Pub>,
    curr_map: &HashMap<Uuid, Pub>,
    dirty: &HashSet<Uuid>,
) -> HashMap<Uuid, Arc<str>> {
    let mut out = HashMap::new();
    for key in dirty {
        let Some(curr) = curr_map.get(key) else {
            continue;
        };
        let snippet: Option<String> = match prev_map.get(key) {
            None => Some(count_snapshot_partial(key, curr).into_string()),
            Some(prev) if prev.name != curr.name || prev.capacity != curr.capacity => {
                Some(count_snapshot_partial(key, curr).into_string())
            }
            Some(prev) => match (prev.count != curr.count, prev.queue != curr.queue) {
                (true, true) => {
                    Some(count_value_and_queue_partial(key, curr.count, &curr.queue).into_string())
                }
                (true, false) => Some(count_value_partial(curr.count).into_string()),
                (false, true) => Some(count_queue_partial(key, &curr.queue).into_string()),
                (false, false) => None,
            },
        };
        if let Some(html) = snippet {
            out.insert(*key, html.into());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_pub(count: usize, active: bool) -> Pub {
        Pub {
            name: "Test Pub".into(),
            color: "#112233".into(),
            count,
            capacity: 100,
            queue: Queue::Short,
            active,
            count_key: "secret".into(),
        }
    }

    #[test]
    fn coalesces_multiple_counts_into_one_partial() {
        let key = Uuid::new_v4();
        let prev = HashMap::from([(key, sample_pub(10, true))]);
        let curr = HashMap::from([(key, sample_pub(42, true))]);
        let dirty = HashSet::from([key]);

        let pubs_html = build_pubs_coalesced_partial(&prev, &curr, &dirty);
        assert_eq!(pubs_html.matches("hx-swap=\"textContent\"").count(), 1);
        assert!(pubs_html.contains(">42<"));

        let count_partials = build_count_coalesced_partials(&prev, &curr, &dirty);
        assert_eq!(count_partials.len(), 1);
        assert!(count_partials[&key].contains(">42<"));
    }

    #[test]
    fn skips_inactive_pub_and_prevents_duplicate_append() {
        let key = Uuid::new_v4();
        let prev_inactive = HashMap::from([(key, sample_pub(10, false))]);
        let curr_inactive = HashMap::from([(key, sample_pub(20, false))]);
        let dirty = HashSet::from([key]);

        // Inactive pub count changes emit nothing on /
        assert!(build_pubs_coalesced_partial(&prev_inactive, &curr_inactive, &dirty).is_empty());

        // Activating emits append once
        let curr_active = HashMap::from([(key, sample_pub(20, true))]);
        let appended = build_pubs_coalesced_partial(&prev_inactive, &curr_active, &dirty);
        assert!(appended.contains("hx-swap=\"append\""));

        // Repeated active=true when already visible emits nothing (no duplicate card)
        assert!(build_pubs_coalesced_partial(&curr_active, &curr_active, &dirty).is_empty());

        // Deactivating emits delete
        let deleted = build_pubs_coalesced_partial(&curr_active, &curr_inactive, &dirty);
        assert!(deleted.contains("hx-swap=\"delete\""));
    }

    #[test]
    fn coalesces_count_and_queue_and_noop_roundtrip() {
        let key = Uuid::new_v4();
        let prev = HashMap::from([(key, sample_pub(10, true))]);

        // Round-trip +1 then -1 produces no output
        let same = HashMap::from([(key, sample_pub(10, true))]);
        let dirty = HashSet::from([key]);
        assert!(build_pubs_coalesced_partial(&prev, &same, &dirty).is_empty());
        assert!(build_count_coalesced_partials(&prev, &same, &dirty).is_empty());

        // Count + queue in same window emits both
        let mut both = sample_pub(15, true);
        both.queue = Queue::Long;
        let curr = HashMap::from([(key, both)]);
        let pubs_html = build_pubs_coalesced_partial(&prev, &curr, &dirty);
        assert!(pubs_html.contains(">15<"));
        assert!(pubs_html.contains("Queue: Long"));

        let count_partials = build_count_coalesced_partials(&prev, &curr, &dirty);
        assert!(count_partials[&key].contains(">15<"));
        assert!(count_partials[&key].contains("count-queue"));
    }

    #[test]
    fn replaces_full_card_on_structural_change() {
        let key = Uuid::new_v4();
        let prev = HashMap::from([(key, sample_pub(10, true))]);
        let mut updated = sample_pub(15, true);
        updated.name = "Renamed Pub".into();
        let curr = HashMap::from([(key, updated)]);
        let dirty = HashSet::from([key]);

        let pubs_html = build_pubs_coalesced_partial(&prev, &curr, &dirty);
        assert!(pubs_html.contains("Renamed Pub"));
        assert!(pubs_html.contains("hx-swap=\"outerHTML\""));

        let count_partials = build_count_coalesced_partials(&prev, &curr, &dirty);
        assert!(count_partials[&key].contains("count-title"));
        assert!(count_partials[&key].contains("Renamed Pub"));
    }

    #[test]
    fn deletes_pub_and_deserializes_lua_payload() {
        let key = Uuid::new_v4();
        let lua_json = format!(r#"{{"version":7,"change":{{"DeletePub":"{key}"}}}}"#);
        let event: PubEvent = serde_json::from_str(&lua_json).unwrap();
        assert_eq!(event.version, 7);

        let prev = HashMap::from([(key, sample_pub(10, true))]);
        let mut curr = prev.clone();
        let mut pubs_dirty = HashSet::new();
        let mut count_dirty = HashSet::new();

        apply_event(&mut curr, event.change, &mut pubs_dirty, &mut count_dirty);
        assert!(!curr.contains_key(&key));
        assert!(pubs_dirty.contains(&key));
        assert!(count_dirty.contains(&key));

        let pubs_html = build_pubs_coalesced_partial(&prev, &curr, &pubs_dirty);
        assert!(pubs_html.contains("hx-swap=\"delete\""));
        assert!(build_count_coalesced_partials(&prev, &curr, &count_dirty).is_empty());
    }
}
