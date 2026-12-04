// Counter cooldown batching, circular progress ring, and SSE connection safety
(function () {
    const COOLDOWN_MS = 1000;
    const REQUEST_TIMEOUT_MS = 5000;
    const SSE_CONFIRM_FALLBACK_MS = 3000;
    const DISCONNECT_ESCALATE_MS = 2500;
    const CONN_LABELS = {
        live: "Live",
        reconnecting: "Reconnecting…",
        offline: "Disconnected",
    };

    let card = null;
    let queued = 0;
    let inFlight = 0;
    let failed = 0;
    let lastVersion = 0;
    let waitVersion = null;
    let conn = "live";

    let cooldownTimer = null;
    let sseFallbackTimer = null;
    let disconnectTimer = null;
    let ringAnim = null;

    const fmt = (n) => (n > 0 ? `+${n}` : `${n}`);

    function stopRingAnim() {
        ringAnim?.cancel();
        ringAnim = null;
    }

    function restartRingAnim() {
        const ring = document.getElementById("count-ring");
        stopRingAnim();
        if (!ring) return;
        ringAnim = ring.animate(
            [{ strokeDashoffset: "150.8" }, { strokeDashoffset: "0" }],
            { duration: COOLDOWN_MS, easing: "linear", fill: "forwards" },
        );
    }

    function render() {
        if (!card) return;

        card.dataset.conn = conn;
        const connText = document.getElementById("count-conn-text");
        if (connText) connText.textContent = CONN_LABELS[conn];

        const slot = document.getElementById("count-cooldown");
        const label = document.getElementById("count-delta");
        if (slot && label) {
            if (queued !== 0) {
                const total = queued + inFlight || queued;
                slot.dataset.state = total > 0 ? "positive" : "negative";
                label.textContent = fmt(total);
            } else if (inFlight !== 0) {
                slot.dataset.state = "sending";
                label.textContent = fmt(inFlight);
                stopRingAnim();
            } else if (failed !== 0) {
                slot.dataset.state = "error";
                label.textContent = "!";
                stopRingAnim();
            } else {
                slot.dataset.state = "idle";
                stopRingAnim();
            }
            slot.setAttribute(
                "aria-hidden",
                String(slot.dataset.state === "idle"),
            );
        }

        const alertEl = document.getElementById("count-alert");
        const alertMsg = document.getElementById("count-alert-msg");
        const retryBtn = document.getElementById("count-retry-btn");
        if (alertEl && alertMsg && retryBtn) {
            const msg = failed
                ? `Failed to save ${fmt(failed)} — server did not confirm`
                : conn === "offline"
                  ? "Connection lost — occupancy may be out of date"
                  : "";
            alertMsg.textContent = msg;
            alertEl.classList.toggle("hidden", !msg);
            alertEl.classList.toggle("flex", Boolean(msg));
            retryBtn.classList.toggle("hidden", !failed);
        }
    }

    function syncCard() {
        const el = document.getElementById("count-card");
        if (el === card) return card;

        clearTimeout(cooldownTimer);
        clearTimeout(sseFallbackTimer);
        clearTimeout(disconnectTimer);
        stopRingAnim();

        card = el;
        queued = inFlight = failed = 0;
        waitVersion = cooldownTimer = sseFallbackTimer = disconnectTimer = null;
        lastVersion = Number(card?.dataset.version || 0);
        conn = navigator.onLine ? "live" : "offline";
        render();
        return card;
    }

    function setConn(next) {
        conn = next;
        render();
    }

    function clearInFlight() {
        clearTimeout(sseFallbackTimer);
        sseFallbackTimer = null;
        waitVersion = null;
        inFlight = 0;
        render();
    }

    async function flush() {
        cooldownTimer = null;
        const toSend = queued;
        if (!toSend) return;

        queued = 0;
        inFlight += toSend;
        render();

        try {
            const res = await fetch("/pub/increase", {
                method: "POST",
                headers: {
                    "Content-Type": "application/x-www-form-urlencoded",
                },
                body: new URLSearchParams({ delta: String(toSend) }),
                signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
            });
            if (!res.ok) throw new Error(`HTTP ${res.status}`);

            const v = Number(res.headers.get("X-Pub-Version") || 0);
            if (v > lastVersion) {
                waitVersion = Math.max(waitVersion ?? 0, v);
                clearTimeout(sseFallbackTimer);
                sseFallbackTimer = setTimeout(
                    clearInFlight,
                    SSE_CONFIRM_FALLBACK_MS,
                );
            } else {
                inFlight -= toSend;
                if (inFlight === 0 && waitVersion === null) clearInFlight();
                else render();
            }
        } catch {
            inFlight -= toSend;
            failed += toSend;
            navigator.vibrate?.([80, 50, 80]);
            render();
        }
    }

    function onTap(delta, btn) {
        if (!syncCard()) return;

        if (btn) {
            btn.classList.remove("count-btn-pressed");
            void btn.offsetWidth;
            btn.classList.add("count-btn-pressed");
            setTimeout(() => btn.classList.remove("count-btn-pressed"), 110);
        }
        navigator.vibrate?.(15);

        queued += delta;
        clearTimeout(cooldownTimer);
        cooldownTimer = null;
        render();

        if (queued !== 0) {
            restartRingAnim();
            cooldownTimer = setTimeout(flush, COOLDOWN_MS);
        }
    }

    document.addEventListener("click", (e) => {
        const btn = e.target.closest("[data-count-delta]");
        if (btn) {
            const delta = parseInt(btn.dataset.countDelta, 10);
            if (delta) onTap(delta, btn);
            return;
        }
        if (e.target.closest("#count-retry-btn") && syncCard() && failed) {
            queued += failed;
            failed = 0;
            clearTimeout(cooldownTimer);
            flush();
        }
    });

    document.addEventListener("keydown", (e) => {
        if (
            e.repeat ||
            !syncCard() ||
            e.target.closest("input, textarea, select")
        )
            return;
        const delta =
            e.key === "ArrowUp" || e.key === "PageUp" || e.key === " "
                ? 1
                : e.key === "ArrowDown" || e.key === "PageDown"
                  ? -1
                  : 0;
        if (delta) {
            e.preventDefault();
            onTap(delta, card.querySelector(`[data-count-delta="${delta}"]`));
        }
    });

    document.addEventListener("htmx:sse:after:connection", (e) => {
        if (!syncCard() || e.target !== card) return;
        clearTimeout(disconnectTimer);
        disconnectTimer = null;
        setConn("live");
    });

    document.addEventListener("htmx:sse:after:message", (e) => {
        if (!syncCard() || e.target !== card) return;
        const id = Number(e.detail?.message?.id || 0);
        if (id > lastVersion) lastVersion = id;
        if (waitVersion !== null && lastVersion >= waitVersion) clearInFlight();
    });

    document.addEventListener("htmx:sse:error", (e) => {
        if (!syncCard() || e.target !== card) return;
        if (conn !== "offline") setConn("reconnecting");
        if (!disconnectTimer) {
            disconnectTimer = setTimeout(() => {
                disconnectTimer = null;
                if (syncCard() && conn !== "live") setConn("offline");
            }, DISCONNECT_ESCALATE_MS);
        }
    });

    document.addEventListener("htmx:sse:close", (e) => {
        if (e.detail?.reason === "removed" || e.detail?.reason === "cleanup")
            return;
        if (!syncCard() || e.target !== card) return;
        clearTimeout(disconnectTimer);
        disconnectTimer = null;
        setConn("offline");
    });

    window.addEventListener("offline", () => {
        if (!syncCard()) return;
        clearTimeout(disconnectTimer);
        disconnectTimer = null;
        setConn("offline");
    });

    window.addEventListener("online", () => {
        if (syncCard() && conn === "offline") setConn("reconnecting");
    });

    window.addEventListener("pagehide", () => {
        if (queued !== 0) {
            navigator.sendBeacon(
                "/pub/increase",
                new URLSearchParams({ delta: String(queued) }),
            );
            queued = 0;
        }
    });

    document.addEventListener("htmx:after:settle", syncCard);
    syncCard();
})();
