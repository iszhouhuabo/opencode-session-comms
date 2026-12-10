// Window half of project-comms ask delivery: a bounded snapshot of this
// window's open local sessions, polled to the server's delivery RPC only while
// the window is attached to the local server. Pure, so a fake host can drive it.
// No presence is cached: each poll carries only the current open tabs.

const ROUTE = "/api/rpc/opencode.project-comms/poll";
const POLL_SECONDS = 5;
const HEARTBEAT_MS = 15000;
const MAX_SESSIONS = 64;
const SESSION_ID = /^[A-Za-z0-9_.:-]{1,128}$/;

// Only this window's tabs on the local server, deduplicated, sorted and bounded.
function snapshot(sessions) {
    const ids = [];
    const seen = {};
    const list = Array.isArray(sessions) ? sessions : [];
    for (let i = 0; i < list.length; i += 1) {
        const entry = list[i];
        if (!entry || entry.serverId !== "local") continue;
        const id = entry.id;
        if (typeof id !== "string" || !SESSION_ID.test(id) || seen[id] === true) continue;
        seen[id] = true;
        ids.push(id);
    }
    ids.sort();
    if (ids.length > MAX_SESSIONS) ids.length = MAX_SESSIONS;
    return ids;
}

// The RPC answer is untrusted shape: accept only a bounded, non-negative pair.
// The server returns the method output as `{ output }` (optionally wrapped in `data`).
function unwrap(response) {
    if (!response || response.ok !== true) return null;
    const body = response.json;
    if (!body || typeof body !== "object" || Array.isArray(body)) return null;
    const output =
        body.output !== undefined
            ? body.output
            : body.data && typeof body.data === "object" && !Array.isArray(body.data)
              ? body.data.output
              : null;
    if (!output || typeof output !== "object" || Array.isArray(output)) return null;
    const delivered = output.delivered;
    const pending = output.pending;
    if (!Number.isInteger(delivered) || delivered < 0) return null;
    if (!Number.isInteger(pending) || pending < 0) return null;
    return { delivered: delivered, pending: pending };
}

// The RPC is served per location, so address the location this window is about:
// the routed session's folder, else the first open local tab's folder.
function scopeDirectory(state, sessions) {
    const routed = state.routedDirectory();
    if (typeof routed === "string" && routed.length > 0) return routed;
    const list = Array.isArray(sessions) ? sessions : [];
    const local = [];
    for (let i = 0; i < list.length; i += 1) {
        const entry = list[i];
        if (!entry || entry.serverId !== "local") continue;
        if (typeof entry.id !== "string" || !SESSION_ID.test(entry.id)) continue;
        if (typeof entry.directory !== "string" || entry.directory.length === 0) continue;
        local.push(entry);
    }
    local.sort(function (a, b) {
        return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
    });
    return local.length > 0 ? local[0].directory : null;
}

function create(deps) {
    return {
        instanceID: deps.instanceID,
        sessions: deps.sessions,
        serverKey: deps.serverKey,
        serverIsLocal: deps.serverIsLocal,
        routedDirectory: deps.routedDirectory,
        encodeUri: deps.encodeUri,
        now: deps.now,
        request: deps.request,
        revision: 0,
        // The last snapshot the server accepted; nil after a failure.
        sentKey: null,
        heartbeatAt: 0,
        // Pending intents reported by the server: keeps polling while the set is unchanged.
        pending: 0,
    };
}

async function tick(state) {
    if (state.serverKey() !== "local" || !state.serverIsLocal()) {
        state.sentKey = null;
        return;
    }

    const sessions = state.sessions();
    const ids = snapshot(sessions);
    if (ids.length === 0) {
        state.sentKey = null;
        return;
    }

    const key = ids.join("\n");
    const now = state.now();
    // A backwards clock also counts as due; a negative elapsed time must not silence polls.
    const heartbeatDue = !(now >= state.heartbeatAt && now < state.heartbeatAt + HEARTBEAT_MS);
    if (state.sentKey === key && !heartbeatDue && state.pending === 0) return;

    // Recheck adjacent to dispatch: an unprefixed request uses this window's server.
    if (state.serverKey() !== "local" || !state.serverIsLocal()) {
        state.sentKey = null;
        return;
    }

    let route = ROUTE;
    try {
        const directory = scopeDirectory(state, sessions);
        if (directory !== null) {
            route = ROUTE + "?location%5Bdirectory%5D=" + state.encodeUri(directory);
        }
    } catch (error) {
        state.sentKey = null;
        return;
    }

    state.revision += 1;
    let response;
    try {
        response = await state.request(route, {
            input: {
                instanceID: state.instanceID,
                revision: state.revision,
                sessionIDs: ids,
            },
        });
    } catch (error) {
        state.sentKey = null;
        return;
    }

    const payload = unwrap(response);
    if (!payload) {
        // A malformed or failed answer is never taken as delivery: retry later.
        state.sentKey = null;
        return;
    }
    state.sentKey = key;
    state.heartbeatAt = now;
    state.pending = payload.pending;
}

module.exports = {
    POLL_SECONDS,
    HEARTBEAT_MS,
    MAX_SESSIONS,
    ROUTE,
    create,
    tick,
    snapshot,
    scopeDirectory,
};
