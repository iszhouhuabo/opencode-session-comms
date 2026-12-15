import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const bin = process.env.OPENCODE_BIN ?? "opencode";
const plugin = resolve(process.env.SESSION_COMMS_PLUGIN_PATH ?? fileURLToPath(new URL("..", import.meta.url)));
const root = await mkdtemp(join(tmpdir(), "comms-offline-"));
const [a, b] = ["frontend", "backend"].map((name) => join(root, name));
const checks = [];
const seen = [];
const password = randomBytes(24).toString("hex");
const authorization = `Basic ${Buffer.from(`opencode:${password}`).toString("base64")}`;
let target, source, releaseBusy;
const busyGate = new Promise((release) => { releaseBusy = release; });

function hasTool(messages) {
  return JSON.stringify(messages.filter((m) => m.role === "tool"));
}
function latestUser(messages) {
  const m = messages.findLast((m) => m.role === "user");
  return typeof m?.content === "string" ? m.content :
    (m?.content ?? []).filter((p) => p.type === "text").map((p) => p.text).join("\n");
}
function action(input) {
  return { index: 0, id: `call_${seen.length}`, type: "function", function: { name: "session_comms", arguments: JSON.stringify(input) } };
}
const fixture = createServer(async (req, res) => {
  try {
    if (req.url !== "/v1/chat/completions") {
      res.writeHead(404).end("{}");
      return;
    }
    let raw = "";
    for await (const part of req) raw += part;
    const body = JSON.parse(raw);
    const messages = body.messages;
    const latest = latestUser(messages);
    const last = messages.at(-1);
    seen.push({ latest, last: last?.role, tools: body.tools?.map((t) => t.function.name) ?? [], result: last?.role === "tool" ? last.content : undefined });
    let call;
    let content = "fixture-complete";
    if (last?.role === "tool") {
      content = `fixture-result: ${hasTool([last])}`;
    } else if (latest === "DEMO-LIST") {
      call = action({ action: "list", connectedOnly: false });
    } else if (latest === "DEMO-SEND") {
      call = action({ action: "send", to: target, directory: b, text: "DEMO-PEER-SEND" });
    } else if (latest === "DEMO-ASK") {
      call = action({ action: "ask", to: target, text: "DEMO-PEER-ASK", timeoutMs: 8000 });
    } else if (latest === "DEMO-BUSY") {
      await busyGate;
      content = "fixture-busy-completed";
    } else if (latest === "DEMO-QUEUE") {
      call = action({ action: "send", to: target, text: "DEMO-PEER-QUEUE" });
    } else if (latest === "DEMO-ONLINE") {
      call = action({ action: "send", to: target, text: "DEMO-PEER-ONLINE" });
    } else if (latest === "DEMO-BACK") {
      call = action({ action: "send", to: source, text: "DEMO-PEER-BACK" });
    } else if (latest.includes("DEMO-PEER-ASK")) {
      const envelope = latest.split("\n").map((line) => {
        try { return JSON.parse(line); } catch { return undefined; }
      }).find((item) => item?.type === "session_comms" && item.kind === "ask");
      const id = envelope?.id ?? latest.match(/req_[0-9A-Za-z_-]+/)?.[0];
      assert.ok(id, "correlated ask ID must reach the model");
      call = action({ action: "reply", replyTo: id, text: "DEMO-CORRELATED-ANSWER" });
    } else if (latest.includes("DEMO-PEER-SEND")) {
      assert.ok(JSON.stringify(messages).includes("DEMO-PRIOR-CONTEXT"));
      content = "fixture-used-prior-context";
    }
    const delta = call ? { role: "assistant", tool_calls: [call] } : { role: "assistant", content };
    const frame = { id: "chatcmpl-fixture", object: "chat.completion.chunk", created: 1, model: body.model };
    if (body.stream) {
      res.writeHead(200, { "Content-Type": "text/event-stream" });
      const send = (choice) => res.write(`data: ${JSON.stringify({ ...frame, choices: [{ index: 0, ...choice }] })}\n\n`);
      send({ delta, finish_reason: null });
      send({ delta: {}, finish_reason: call ? "tool_calls" : "stop" });
      res.end("data: [DONE]\n\n");
    } else {
      res.writeHead(200, { "Content-Type": "application/json" });
      const { tool_calls, ...message } = delta;
      res.end(JSON.stringify({
        ...frame, object: "chat.completion", choices: [{ index: 0, message: tool_calls
          ? { ...message, tool_calls: tool_calls.map(({ index, ...tool }) => tool) } : message,
        finish_reason: call ? "tool_calls" : "stop" }],
        usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 },
      }));
    }
  } catch (error) {
    console.error("Model fixture:", error);
    res.writeHead(500).end("{}");
  }
});

let child;
let serverLog = "";
let base;
const projectQuery = (directory) => `location[directory]=${encodeURIComponent(directory)}`;
async function request(path, body, directory) {
  const url = `${base}${path}${directory ? `?${projectQuery(directory)}` : ""}`;
  const result = await fetch(url, {
    method: body === undefined ? "GET" : "POST",
    headers: { authorization, "content-type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    signal: AbortSignal.timeout(12000),
  });
  const text = await result.text();
  assert.ok(result.ok, `${path}: HTTP ${result.status}: ${text}`);
  return text ? JSON.parse(text) : undefined;
}
async function until(check, label, timeout = 10000) {
  const end = Date.now() + timeout;
  do {
    if (await check()) return;
    await delay(50);
  } while (Date.now() < end);
  throw new Error(`Timed out: ${label}`);
}
const session = (id, suffix = "") => `/api/session/${id}${suffix}`;
const prompt = (id, text) => request(session(id, "/prompt"), { text, delivery: "queue", resume: true });
const rpc = (name, input, directory = a) => request(`/api/rpc/opencode.session-comms/${name}`, { input }, directory);
const saw = (text, role = "user") => seen.some((x) => x.latest.includes(text) && x.last === role);
const result = (text, marker) => seen.some((x) => x.latest.includes(text) && JSON.stringify(x.result ?? "").includes(marker));
const ids = async () => (await request("/api/session")).data.map((x) => x.id).sort();

try {
  for (const d of [a, b, ...["home", "config/opencode", "data", "state", "cache", "tmp"].map((name) => join(root, name))]) await mkdir(d, { recursive: true });
  for (const directory of [a, b]) {
    execFileSync("git", ["init", "-q", directory]);
    await writeFile(join(directory, "README.md"), `# ${directory}\n`);
    execFileSync("git", ["-C", directory, "add", "README.md"]);
    execFileSync("git", ["-C", directory, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "init"]);
  }
  await new Promise((done) => fixture.listen(0, "127.0.0.1", done));
  await writeFile(join(root, "config/opencode/opencode.json"), JSON.stringify({
    plugins: [plugin], update: "disable", warming: false, model: "fixture/coder",
    providers: {
      fixture: {
        name: "Fixture", package: "@opencode/ai/providers/openai-compatible",
        settings: { baseURL: `http://127.0.0.1:${fixture.address().port}/v1` },
        models: { coder: { capabilities: { tools: true, input: ["text"], output: ["text"] }, limit: { context: 32768, output: 4096 } } },
      },
    },
    policies: [
      { action: "provider.use", resource: "*", effect: "deny" },
      { action: "provider.use", resource: "fixture", effect: "allow" },
    ],
  }));
  const env = {
    PATH: process.env.PATH, HOME: join(root, "home"), XDG_CONFIG_HOME: join(root, "config"),
    XDG_DATA_HOME: join(root, "data"), XDG_STATE_HOME: join(root, "state"),
    XDG_CACHE_HOME: join(root, "cache"), XDG_RUNTIME_DIR: join(root, "state"), TMPDIR: join(root, "tmp"),
    OPENCODE_PASSWORD: password, OPENCODE_DISABLE_MODELS_FETCH: "1", OPENCODE_DISABLE_AUTOUPDATE: "1",
  };
  const version = execFileSync(bin, ["--version"], { env, encoding: "utf8", timeout: 10000 }).trim();
  function start() {
    child = spawn(bin, ["serve", "--stdio", "--port", "0"], { cwd: a, env, stdio: ["pipe", "pipe", "pipe"] });
    child.stderr.on("data", (chunk) => { serverLog += chunk; });
    return new Promise((done, reject) => {
      const timer = setTimeout(() => reject(new Error("OpenCode startup timed out")), 20000);
      const out = createInterface({ input: child.stdout });
      out.on("line", (line) => {
        try {
          const url = JSON.parse(line).url;
          if (typeof url === "string" && url.startsWith("http://127.0.0.1:")) {
            clearTimeout(timer);
            done(url);
          }
        } catch {}
      });
      child.once("error", (e) => { clearTimeout(timer); reject(e); });
      child.once("exit", (code) => { clearTimeout(timer); reject(new Error(`OpenCode exited ${code}`)); });
    });
  }
  async function stop() {
    if (!child || child.exitCode !== null) return;
    const old = child;
    await new Promise((done) => {
      const timer = setTimeout(() => old.kill("SIGKILL"), 2000);
      old.once("exit", () => { clearTimeout(timer); done(); });
      old.kill("SIGTERM");
    });
  }
  const create = (directory, title) => request("/api/session", {
    title, location: { directory }, model: { providerID: "fixture", id: "coder" },
    permissions: ["send", "ask", "reply"].map((name) => ({ action: `session_comms.${name}`, resource: "*", effect: "allow" })),
  });
  base = await start();
  const frontend = (await create(a, "Frontend")).data;
  const backend = (await create(b, "Backend")).data;
  source = frontend.id;
  target = backend.id;
  const [projectA, projectB] = await Promise.all([a, b].map((directory) => request("/api/location", undefined, directory)));
  assert.equal(frontend.location.directory, a);
  assert.equal(backend.location.directory, b);
  assert.notEqual((projectA.data ?? projectA).project.id, (projectB.data ?? projectB).project.id);
  assert.ok(!frontend.parentID && !backend.parentID);
  const prior = await prompt(target, "DEMO-PRIOR-CONTEXT");
  await until(() => saw("DEMO-PRIOR-CONTEXT"), "seed backend history");
  await until(async () => {
    const data = (await request(session(target, "/context"))).data;
    return JSON.stringify(data).includes("fixture-complete");
  }, "seed assistant output");
  await stop();
  base = await start();
  assert.deepEqual(await ids(), [source, target].sort());
  await prompt(source, "DEMO-LIST");
  await until(() => result("DEMO-LIST", target), "agent lists historical target with no presence");
  const roster = await rpc("list", { connectedOnly: true });
  assert.deepEqual((roster.output ?? roster).sessions, []);
  checks.push("historical discovery after process restart, distinct Git projects, no presence");
  await prompt(source, "DEMO-SEND");
  await until(async () => {
    const data = (await request(session(target, "/context"))).data;
    return JSON.stringify(data).includes("fixture-used-prior-context");
  }, "target processed queued cross-project send with original context");
  checks.push("cross-project agent send wakes saved target and keeps prior context");
  await prompt(source, "DEMO-ASK");
  await until(() => result("DEMO-ASK", "DEMO-CORRELATED-ANSWER"), "offline ask gets correlated tool reply");
  checks.push("offline ask returns the recipient agent's correlated reply through the original waiter");
  await prompt(target, "DEMO-BACK");
  await until(() => saw("DEMO-PEER-BACK"), "reverse delivery wakes frontend with no presence");
  checks.push("reverse agent delivery without presence");
  await prompt(target, "DEMO-BUSY");
  await until(() => saw("DEMO-BUSY"), "backend intentionally busy");
  await prompt(source, "DEMO-QUEUE");
  await until(() => result("DEMO-QUEUE", "Queued"), "queue admission while backend busy");
  assert.ok(!saw("DEMO-PEER-QUEUE"));
  releaseBusy();
  await until(() => saw("DEMO-PEER-QUEUE"), "queue processes after busy turn");
  checks.push("busy recipient queues without interrupt, then processes the message");
  await rpc("register", { instanceID: "runtime-fixture", sessionID: target, revision: 1 });
  const connected = await rpc("list", { connectedOnly: true });
  assert.ok((connected.output ?? connected).sessions.some(({ id }) => id === target));
  await prompt(source, "DEMO-ONLINE");
  await until(() => saw("DEMO-PEER-ONLINE"), "registered recipient receives");
  checks.push("online presence filtering and online delivery via the same native API");
  assert.deepEqual(await ids(), [source, target].sort());
  assert.equal((await request(session(target))).data.parentID ?? null, null);
  const history = JSON.stringify((await request(session(target, "/context"))).data);
  assert.ok(history.includes(prior.data.id));
  checks.push("no new session or child; original history remains");
  console.log(JSON.stringify({ version, model: "deterministic loopback fixture", checks }, null, 2));
  await stop();
} catch (error) {
  console.error(error);
  console.error(JSON.stringify({ checks, modelCalls: seen }, null, 2).slice(-12000));
  console.error(serverLog.split(password).join("<redacted>").slice(-6000));
  process.exitCode = 1;
} finally {
  releaseBusy();
  if (child && child.exitCode === null) child.kill("SIGKILL");
  await new Promise((done) => { fixture.close(done); fixture.closeAllConnections(); });
  await rm(root, { recursive: true, force: true });
}
