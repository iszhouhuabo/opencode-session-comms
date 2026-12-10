// Project Comms window half: one poll loop per window. Each window sees only
// its own tabs, so it reports exactly those open session IDs and the server
// decides what, if anything, may be delivered. Nothing here sends mail or reads
// peer text.

const plugin = require("@opencode/plugin");
const poll = require("@self/poll");

module.exports = plugin.defineWindow((ctx) => {
    const Sessions = ctx.GetService("Sessions");
    const Server = ctx.GetService("Server");
    const Servers = ctx.GetService("Servers");
    const System = ctx.GetService("System");

    const state = poll.create({
        instanceID: System.RandomId(),
        sessions: function () {
            return Sessions.Open();
        },
        serverKey: function () {
            return Servers.Current();
        },
        serverIsLocal: function () {
            return Server.IsLocal();
        },
        routedDirectory: function () {
            const routed = Sessions.Routed();
            return routed && routed.serverId === "local" && typeof routed.directory === "string"
                ? routed.directory
                : null;
        },
        encodeUri: function (text) {
            return Server.EncodeUri(text);
        },
        now: function () {
            return System.Now();
        },
        request: function (path, body) {
            return Server.RequestAsync("POST", path, body);
        },
    });

    task.spawn(async function () {
        for (;;) {
            try {
                await poll.tick(state);
            } catch (error) {
                // A failed poll keeps the durable mail; the next tick retries.
            }
            await task.wait(poll.POLL_SECONDS);
        }
    });
});
