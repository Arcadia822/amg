import { test, mock } from "bun:test";
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

mock.module("@sinclair/typebox", () => ({ Type: { Unsafe: (schema: unknown) => schema } }));
// Load after mocking the optional native dependency so the real hook boundary can run standalone.
const { default: extension } = await import("./index.ts");

async function nextTurn(): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setImmediate(resolve);
  await promise;
}

async function waitFor(predicate: () => boolean): Promise<void> {
  for (let turn = 0; turn < 100; turn++) {
    if (predicate()) return;
    await nextTurn();
  }
  assert.ok(predicate(), "lifecycle request or frame did not arrive");
}

type Attach = {
  id: string;
  claim: string;
  previous: string;
  generation: string;
  signal: AbortSignal;
  accepted: boolean;
  controller?: ReadableStreamDefaultController<Uint8Array>;
};

async function lifecycleHarness(debug = true) {
  const oldFetch = globalThis.fetch;
  const oldURL = process.env.AMG_URL;
  const oldToken = process.env.AMG_TOKEN_FILE;
  const oldError = console.error;
  const oldDebugLog = process.env.AMG_DEBUG_LOG_FILE;
  const logDir = mkdtempSync(join(tmpdir(), "amg-omp-lifecycle-"));
  const logFile = join(logDir, "receiver.jsonl");
  const requests: string[] = [];
  const attaches: Attach[] = [];
  const stderr: string[] = [];
  const generations = new Map<string, string>();
  const claims = new Map<string, Map<string, string>>();
  const liveAttaches = new Map<string, Attach>();
  const attachWaiters: Array<(attach: Attach) => void> = [];
  const lostResponses = new Map<Attach, () => void>();
  const ended = new Set<string>();
  const heartbeats: Array<{ generation: string; respond: () => void }> = [];
  let nextGeneration = 0;
  let holdHeartbeat = false;
  let loseReconnectFor = "";
  let loseInitialFor = "";
  process.env.AMG_URL = "http://gateway.test";
  delete process.env.AMG_TOKEN_FILE;
  if (debug) process.env.AMG_DEBUG_LOG_FILE = logFile;
  else delete process.env.AMG_DEBUG_LOG_FILE;
  console.error = (...args) => stderr.push(args.join(" "));
  globalThis.fetch = (async (input, init) => {
    const path = new URL(String(input)).pathname;
    requests.push(path);
    if (path === "/api/v1/tool-schemas") return Response.json([{ name: "amg_apps", description: "Apps", inputSchema: { type: "object" } }]);
    if (path === "/api/v1/sessions") {
      const { id } = JSON.parse(String(init!.body));
      return ended.has(id) ? new Response("session already ended", { status: 400 }) : Response.json({ owner_id: "hornet" });
    }
    const id = decodeURIComponent(path.split("/")[4] ?? "");
    if (path.endsWith("/endpoint/heartbeat")) {
      const { generation } = JSON.parse(String(init!.body));
      const pending = Promise.withResolvers<Response>();
      const respond = () => pending.resolve(generations.get(id) === generation && !ended.has(id)
        ? Response.json({}) : new Response("stale heartbeat", { status: 400 }));
      heartbeats.push({ generation, respond });
      if (!holdHeartbeat) respond();
      return pending.promise;
    }
    if (path.endsWith("/endpoint")) {
      const signal = init!.signal!;
      const headers = new Headers(init!.headers);
      const claim = headers.get("X-AMG-Endpoint-Claim") ?? "";
      const previous = headers.get("X-AMG-Endpoint-Generation") ?? "";
      const claimed = claims.get(id)?.get(claim);
      const accepted = !!claim && !ended.has(id)
        && (!previous || previous === generations.get(id))
        && (claimed ? claimed === generations.get(id) : !previous);
      const generation = accepted ? claimed || `ep-${++nextGeneration}` : generations.get(id) ?? "";
      const attach: Attach = { id, claim, previous, generation, signal, accepted };
      attaches.push(attach);
      for (const resolve of attachWaiters.splice(0)) resolve(attach);
      if (!accepted) return new Response("endpoint generation is not current", { status: 400 });
      generations.set(id, generation);
      if (!claims.has(id)) claims.set(id, new Map());
      claims.get(id)!.set(claim, generation);
      liveAttaches.get(id)?.controller?.close();
      liveAttaches.set(id, attach);
      signal.addEventListener("abort", () => {
        if (liveAttaches.get(id) === attach) liveAttaches.delete(id);
      }, { once: true });
      if ((!previous && loseInitialFor === id) || (previous && loseReconnectFor === id)) {
        if (previous) loseReconnectFor = ""; else loseInitialFor = "";
        const { promise, reject } = Promise.withResolvers<Response>();
        lostResponses.set(attach, () => reject(new TypeError("response lost after attach committed")));
        signal.addEventListener("abort", () => reject(new DOMException("response lost", "AbortError")), { once: true });
        return promise;
      }
      return new Response(new ReadableStream<Uint8Array>({ start(controller) {
        attach.controller = controller;
        signal.addEventListener("abort", () => controller.error(new DOMException("aborted", "AbortError")), { once: true });
      } }), { headers: { "Content-Type": "text/event-stream", "X-AMG-Endpoint-Generation": generation } });
    }
    if (path.endsWith("/end")) {
      const headers = new Headers(init!.headers);
      const claim = headers.get("X-AMG-Endpoint-Claim")?.trim() ?? "";
      const generation = headers.get("X-AMG-Endpoint-Generation")?.trim() ?? "";
      if (headers.get("X-AMG-Session-ID") !== id || (!claim && !generation)) {
        return new Response("session finalization requires its ownership receipt", { status: 403 });
      }
      if (ended.has(id)) return new Response("session already ended", { status: 400 });
      const current = generations.get(id);
      const claimed = claims.get(id)?.get(claim);
      if ((claim && (!claimed || claimed !== current)) || (generation && generation !== current)) {
        return new Response("endpoint ownership is not current", { status: 400 });
      }
      ended.add(id);
      liveAttaches.get(id)?.controller?.close();
      liveAttaches.delete(id);
      return Response.json({ ok: true });
    }
    return Response.json([]);
  }) as typeof fetch;
  const processes: Array<{ emit: (name: string, event?: unknown) => Promise<void>; setID: (id: string) => void; setIdle: (idle: boolean) => void; messages: unknown[]; deliveries: unknown[] }> = [];
  const launch = async (initialID: string) => {
    let currentID = initialID;
    let idle = true;
    const handlers = new Map<string, Function>();
    const messages: unknown[] = [];
    const deliveries: unknown[] = [];
    const ctx = { cwd: "/worker", sessionManager: { getSessionId: () => currentID }, hasUI: false, isIdle: () => idle };
    await extension({ on: (name: string, handler: Function) => handlers.set(name, handler), registerTool() {}, getAllTools: () => [], sendMessage: (message: unknown, options: unknown) => { messages.push(message); deliveries.push(options); } } as any);
    const process = {
      emit: async (name: string, event: unknown = {}) => {
        assert.ok(handlers.has(name), `missing real hook: ${name}`);
        await handlers.get(name)!(event, ctx);
      },
      setID: (id: string) => { currentID = id; },
      setIdle: (value: boolean) => { idle = value; },
      messages,
      deliveries,
    };
    processes.push(process);
    return process;
  };
  const frame = (attach: Attach, event: string, value: unknown) => {
    assert.ok(attach.controller, "attach did not deliver a stream response");
    attach.controller.enqueue(new TextEncoder().encode(`event: ${event}\ndata: ${JSON.stringify(value)}\n\n`));
  };
  const task = (attach: Attach, eventID: string) => frame(attach, "task_message", {
    event_id: eventID, task_id: "task-1", content: eventID, from: "caller", reply_to: "agent://@amg/task-1",
  });
  return {
    requests, attaches, generations, claims, ended, heartbeats, launch, frame, task,
    get diagnostics(): string[] {
      if (!existsSync(logFile)) return [];
      return readFileSync(logFile, "utf8").trimEnd().split("\n").map((line) => JSON.parse(line).message);
    },
    nextAttach: () => {
      const { promise, resolve } = Promise.withResolvers<Attach>();
      attachWaiters.push(resolve);
      return promise;
    },
    loseInitial: (id: string) => { loseInitialFor = id; },
    dropResponse: (attach: Attach) => {
      const drop = lostResponses.get(attach);
      assert.ok(drop, "attach must have committed without returning headers");
      drop();
      lostResponses.delete(attach);
    },
    restart: () => {
      for (const attach of liveAttaches.values()) attach.controller?.close();
      liveAttaches.clear();
    },
    holdHeartbeat: () => { holdHeartbeat = true; },
    releaseHeartbeats: () => { holdHeartbeat = false; for (const heartbeat of heartbeats) heartbeat.respond(); },
    loseReconnect: (id: string) => { loseReconnectFor = id; },
    async cleanup() {
      try {
        for (const process of processes) await process.emit("session_shutdown");
        for (const heartbeat of heartbeats) heartbeat.respond();
        await nextTurn();
      } finally {
        globalThis.fetch = oldFetch;
        console.error = oldError;
        if (oldURL === undefined) delete process.env.AMG_URL; else process.env.AMG_URL = oldURL;
        if (oldToken === undefined) delete process.env.AMG_TOKEN_FILE; else process.env.AMG_TOKEN_FILE = oldToken;
        if (oldDebugLog === undefined) delete process.env.AMG_DEBUG_LOG_FILE; else process.env.AMG_DEBUG_LOG_FILE = oldDebugLog;
        rmSync(logDir, { recursive: true, force: true });
      }
      assert.deepEqual(stderr, []);
    },
  };
}

test("OMP delayed heartbeat rejection cannot reclaim a replacement; shutdown, switches and ended registration stay visible", async () => {
  const gateway = await lifecycleHarness();
  try {
    const a = await gateway.launch("real-omp");
    await a.emit("session_start");
    const first = gateway.attaches[0];
    gateway.task(first, "initial-a");
    await waitFor(() => a.messages.length === 1);
    gateway.holdHeartbeat();
    gateway.frame(first, "heartbeat", { generation: first.generation, challenge_id: "old" });
    await waitFor(() => gateway.heartbeats.length === 1);

    const b = await gateway.launch("real-omp");
    await b.emit("session_start");
    const replacement = gateway.attaches[1];
    gateway.task(replacement, "initial-b");
    await waitFor(() => b.messages.length === 1);
    assert.notEqual(first.generation, replacement.generation);
    assert.equal(gateway.attaches.length, 2, "heartbeat response must still be pending during replacement");
    gateway.releaseHeartbeats();
    await waitFor(() => gateway.attaches.length === 3);
    const refused = gateway.attaches[2];
    assert.equal(refused.previous, first.generation);
    assert.equal(refused.accepted, false);
    assert.equal(gateway.generations.get("real-omp"), replacement.generation);
    assert.equal(first.signal.aborted, true);
    assert.equal(replacement.signal.aborted, false);

    gateway.frame(replacement, "heartbeat", { generation: replacement.generation, challenge_id: "current" });
    gateway.task(replacement, "after-stale-rejection");
    await waitFor(() => gateway.heartbeats.length === 2 && b.messages.length === 2);
    assert.equal(gateway.attaches.length, 3);
    await a.emit("session_shutdown");
    assert.equal(replacement.signal.aborted, false);
    assert.equal(gateway.requests.some((path) => path.endsWith("/end")), false);

    b.setID("new-real-omp");
    await b.emit("session_switch", { reason: "new" });
    assert.equal(replacement.signal.aborted, true);
    assert.equal(gateway.attaches.at(-1)!.id, "new-real-omp");
    assert.equal(gateway.attaches.at(-1)!.previous, "");
    gateway.ended.add("ended-real-omp");
    const c = await gateway.launch("ended-real-omp");
    const before = gateway.attaches.length;
    await c.emit("session_start");
    assert.equal(gateway.attaches.length, before);
    assert.match(gateway.diagnostics.join("\n"), /Failed to register session: 400 session already ended/);
  } finally {
    await gateway.cleanup();
  }
});

test("OMP registration refusal is quiet with receiver logging disabled", async () => {
  const gateway = await lifecycleHarness(false);
  try {
    gateway.ended.add("ended-real-omp");
    const session = await gateway.launch("ended-real-omp");
    await session.emit("session_start");
    assert.ok(gateway.requests.includes("/api/v1/sessions"));
    assert.equal(gateway.attaches.length, 0);
    assert.deepEqual(gateway.diagnostics, []);
  } finally {
    await gateway.cleanup();
  }
});

test("OMP resumes its retained generation after before-switch reconnect commits without delivering a response", async () => {
  const gateway = await lifecycleHarness();
  try {
    const process = await gateway.launch("session-a");
    await process.emit("session_start");
    const initial = gateway.attaches[0];
    gateway.task(initial, "initial-a");
    await waitFor(() => process.messages.length === 1);

    gateway.loseReconnect("session-a");
    await process.emit("session_before_switch");
    const interrupted = gateway.attaches[1];
    assert.equal(interrupted.previous, initial.generation);
    assert.equal(interrupted.generation, initial.generation);
    assert.equal(interrupted.accepted, true);
    assert.equal(interrupted.controller, undefined, "committed attach must not deliver response headers");
    assert.equal(initial.signal.aborted, true);

    process.setID("session-b");
    await process.emit("session_switch", { reason: "new" });
    assert.equal(interrupted.signal.aborted, true);
    const other = gateway.attaches[2];
    assert.equal(other.id, "session-b");
    assert.equal(other.previous, "");
    gateway.task(other, "initial-b");
    await waitFor(() => process.messages.length === 2);

    await process.emit("session_before_switch");
    const reconnect = gateway.attaches[3];
    assert.equal(reconnect.previous, other.generation);
    assert.equal(reconnect.generation, other.generation);
    process.setID("session-a");
    await process.emit("session_switch", { reason: "resume" });
    const resumed = gateway.attaches[4];
    assert.equal(reconnect.signal.aborted, true);
    assert.equal(resumed.id, "session-a");
    assert.equal(resumed.previous, initial.generation);
    assert.equal(resumed.generation, initial.generation);
    assert.equal(resumed.accepted, true);
    gateway.task(resumed, "resumed-a");
    await waitFor(() => process.messages.length === 3);

    await process.emit("session_before_switch");
    const cancelledSwitch = gateway.attaches[5];
    assert.equal(cancelledSwitch.previous, initial.generation);
    assert.equal(cancelledSwitch.generation, initial.generation);
    gateway.task(cancelledSwitch, "cancelled-switch-a");
    await waitFor(() => process.messages.length === 4);
    assert.equal(gateway.attaches.every((attach) => attach.accepted), true);
    assert.equal(gateway.requests.some((path) => path.endsWith("/end")), false);
    assert.equal(gateway.diagnostics.some((message) => message.includes("endpoint rejected")), false);
  } finally {
    await gateway.cleanup();
  }
});

for (const retry of ["delayed", "forced"] as const) {
  test(`OMP ${retry} retries of a lost initial response cannot reclaim a replacement`, async () => {
    const gateway = await lifecycleHarness();
    try {
      gateway.loseInitial("lost-initial");
      const a = await gateway.launch("lost-initial");
      await a.emit("session_start");
      const initial = gateway.attaches[0];
      assert.ok(initial.claim);
      assert.equal(initial.previous, "");
      assert.equal(initial.accepted, true);
      assert.equal(initial.controller, undefined, "A must not learn its committed generation");
      assert.equal(gateway.claims.get(initial.id)?.get(initial.claim), initial.generation);

      const b = await gateway.launch("lost-initial");
      await b.emit("session_start");
      const replacement = gateway.attaches[1];
      assert.notEqual(replacement.claim, initial.claim);
      assert.notEqual(replacement.generation, initial.generation);
      gateway.task(replacement, "replacement-b");
      await waitFor(() => b.messages.length === 1);

      const retryArrives = gateway.nextAttach();
      if (retry === "delayed") gateway.dropResponse(initial);
      else await a.emit("session_before_switch");
      const refused = await retryArrives;
      assert.equal(refused.claim, initial.claim);
      assert.equal(refused.previous, "", "A's lost response must leave generation unknown");
      assert.equal(refused.accepted, false);
      await waitFor(() => gateway.diagnostics.some((message) => message.includes("notification endpoint rejected")));

      await a.emit("session_before_switch");
      const forcedRefused = gateway.attaches.at(-1)!;
      assert.notEqual(forcedRefused, refused);
      assert.equal(forcedRefused.claim, initial.claim);
      assert.equal(forcedRefused.previous, "");
      assert.equal(forcedRefused.accepted, false);
      assert.equal(gateway.generations.get(initial.id), replacement.generation);
      assert.equal(gateway.claims.get(initial.id)?.size, 2);
      assert.equal(replacement.signal.aborted, false);
      gateway.task(replacement, "after-refused-a");
      await waitFor(() => b.messages.length === 2);
      assert.equal(a.messages.length, 0);

      const reconnectArrives = gateway.nextAttach();
      gateway.restart();
      const reconnected = await reconnectArrives;
      assert.equal(reconnected.claim, replacement.claim);
      assert.equal(reconnected.previous, replacement.generation);
      assert.equal(reconnected.generation, replacement.generation);
      assert.equal(reconnected.accepted, true);
      gateway.task(reconnected, "after-gateway-restart");
      await waitFor(() => b.messages.length === 3);

      await a.emit("session_before_switch");
      const refusedAfterRestart = gateway.attaches.at(-1)!;
      assert.equal(refusedAfterRestart.claim, initial.claim);
      assert.equal(refusedAfterRestart.previous, "");
      assert.equal(refusedAfterRestart.accepted, false);
      assert.equal(gateway.generations.get(initial.id), replacement.generation);
      gateway.task(reconnected, "after-stale-retry-on-restarted-gateway");
      await waitFor(() => b.messages.length === 4);

      await a.emit("session_shutdown");
      assert.equal(reconnected.signal.aborted, false);
      await b.emit("session_shutdown");
      assert.equal(reconnected.signal.aborted, true);
      assert.equal(gateway.ended.has(initial.id), false);
      assert.equal(gateway.requests.some((path) => path.endsWith("/end")), false);
      const resumedProcess = await gateway.launch(initial.id);
      await resumedProcess.emit("session_start");
      const resumed = gateway.attaches.at(-1)!;
      assert.equal(resumed.accepted, true);
      assert.notEqual(resumed.claim, replacement.claim);
      assert.notEqual(resumed.generation, replacement.generation);
      gateway.task(resumed, "resumed-after-shutdown");
      await waitFor(() => resumedProcess.messages.length === 1);
    } finally {
      await gateway.cleanup();
    }
  });
}

test("OMP notification hints appear only when the summary needs the full event", async () => {
  const gateway = await lifecycleHarness();
  try {
    const process = await gateway.launch("notification-summary");
    await process.emit("session_start");
    const attach = gateway.attaches.at(-1)!;
    const cases = [
      { summary: { title: "消息", body: "完整正文…" }, needsOpen: false },
      { summary: { title: "消息", body: "完整正文", truncated: false }, needsOpen: false },
      { summary: { title: "消息", body: "被截断的正文", truncated: true }, needsOpen: true },
      { summary: { title: "被截断的标题", body: "完整正文", truncated: true }, needsOpen: true },
      { summary: { title: "图片", body: "(image 消息)", truncated: true }, needsOpen: true },
      { summary: { title: "附件", body: "(file 消息)", truncated: true }, needsOpen: true },
      { summary: { title: "只有标题" }, needsOpen: true },
      { summary: { body: "" }, needsOpen: true },
      { summary: { body: " \n\t" }, needsOpen: true },
      { summary: undefined, needsOpen: true },
    ];
    for (const [index, { summary, needsOpen }] of cases.entries()) {
      const eventID = `evt-"summary-${index}\\test`;
      gateway.frame(attach, "notification", { event_id: eventID, app_id: "lark", summary });
      await waitFor(() => process.messages.length === index + 1);
      const message = process.messages[index] as { content: string; details: { event_id: string } };
      assert.equal(message.details.event_id, eventID);
      assert.equal(message.content.includes("amg_open"), needsOpen, JSON.stringify(summary));
      assert.equal(message.content.includes("amg_notifications"), false);
      if (needsOpen) {
        assert.ok(message.content.endsWith(`Use amg_open(${JSON.stringify({ event_id: eventID })}) for the full content.`));
      } else {
        assert.equal(message.content, `[AMG] lark notification: ${summary!.title} - ${summary!.body}`);
      }
    }
  } finally {
    await gateway.cleanup();
  }
});

test("an idle session is woken on the unsuppressed path; a busy one keeps the step-boundary aside", async () => {
  const gateway = await lifecycleHarness();
  try {
    const process = await gateway.launch("wake-delivery");
    await process.emit("session_start");
    const attach = gateway.attaches.at(-1)!;
    gateway.frame(attach, "notification", { event_id: "evt-idle", app_id: "lark", summary: { title: "空闲", body: "唤醒" } });
    await waitFor(() => process.deliveries.length === 1);
    assert.deepEqual(process.deliveries[0], { triggerTurn: true });
    process.setIdle(false);
    gateway.frame(attach, "notification", { event_id: "evt-busy", app_id: "lark", summary: { title: "忙碌", body: "注入" } });
    await waitFor(() => process.deliveries.length === 2);
    assert.deepEqual(process.deliveries[1], { deliverAs: "aside", triggerTurn: true });
  } finally {
    await gateway.cleanup();
  }
});

test("OMP holds turn-end notifications across provider tool gaps and drops held frames on session switch", async () => {
  const prevHold = process.env.AMG_TURN_HOLD_MS;
  process.env.AMG_TURN_HOLD_MS = "25";
  const gateway = await lifecycleHarness();
  try {
    const process = await gateway.launch("hold-sess");
    await process.emit("session_start");
    const attach = gateway.attaches.at(-1)!;

    await process.emit("turn_start", { provider: "anthropic" });
    await process.emit("tool_execution_start", { toolCallId: "t-1" });
    await process.emit("tool_execution_end", { toolCallId: "t-1" });
    await process.emit("turn_end", { provider: "anthropic" });

    gateway.frame(attach, "notification", { event_id: "evt-held-1", app_id: "lark", summary: { title: "延后", body: "防截断" } });
    await nextTurn();
    assert.equal(process.messages.length, 0, "notification arriving immediately after tool_execution_end must enter hold window");

    await new Promise((r) => setTimeout(r, 45));
    await waitFor(() => process.messages.length === 1);
    assert.equal((process.messages[0] as { details: { event_id: string } }).details.event_id, "evt-held-1");

    // Held frame must be dropped cleanly when session switches before settle completes.
    await process.emit("turn_start", { provider: "anthropic" });
    await process.emit("turn_end", { provider: "anthropic" });
    gateway.frame(attach, "notification", { event_id: "evt-switch-drop", app_id: "lark", summary: { title: "切换", body: "丢弃" } });
    await nextTurn();
    assert.equal(process.messages.length, 1);
    await process.emit("session_before_switch");
    process.setID("hold-sess-2");
    await process.emit("session_switch");
    await new Promise((r) => setTimeout(r, 45));
    assert.equal(process.messages.length, 1);
  } finally {
    if (prevHold === undefined) delete process.env.AMG_TURN_HOLD_MS;
    else process.env.AMG_TURN_HOLD_MS = prevHold;
    await gateway.cleanup();
  }
});
