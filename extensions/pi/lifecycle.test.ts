import { test, mock } from "bun:test";
import assert from "node:assert/strict";

mock.module("@sinclair/typebox", () => ({ Type: { Unsafe: (schema: unknown) => schema } }));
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
  previous: string;
  generation: string;
  signal: AbortSignal;
  accepted: boolean;
  controller?: ReadableStreamDefaultController<Uint8Array>;
};

async function lifecycleHarness() {
  const oldFetch = globalThis.fetch;
  const oldURL = process.env.AMG_URL;
  const oldToken = process.env.AMG_TOKEN_FILE;
  const oldError = console.error;
  const requests: string[] = [];
  const attaches: Attach[] = [];
  const diagnostics: string[] = [];
  const generations = new Map<string, string>();
  const ended = new Set<string>();
  const heartbeats: Array<{ generation: string; respond: () => void }> = [];
  let nextGeneration = 0;
  let holdHeartbeat = false;
  process.env.AMG_URL = "http://gateway.test";
  delete process.env.AMG_TOKEN_FILE;
  console.error = (...args) => diagnostics.push(args.join(" "));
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
      const previous = new Headers(init!.headers).get("X-AMG-Endpoint-Generation") ?? "";
      const accepted = !ended.has(id) && (!previous || previous === generations.get(id));
      const generation = accepted ? previous || `ep-${++nextGeneration}` : generations.get(id) ?? "";
      const attach: Attach = { id, previous, generation, signal, accepted };
      attaches.push(attach);
      if (!accepted) return new Response("endpoint generation is not current", { status: 400 });
      generations.set(id, generation);
      return new Response(new ReadableStream<Uint8Array>({ start(controller) {
        attach.controller = controller;
        signal.addEventListener("abort", () => controller.error(new DOMException("aborted", "AbortError")), { once: true });
      } }), { headers: { "Content-Type": "text/event-stream", "X-AMG-Endpoint-Generation": generation } });
    }
    if (path.endsWith("/end")) ended.add(id);
    return Response.json([]);
  }) as typeof fetch;
  const processes: Array<{ emit: (name: string) => Promise<void>; setID: (id: string) => void; messages: unknown[] }> = [];
  const launch = async (initialID: string) => {
    let currentID = initialID;
    const handlers = new Map<string, Function>();
    const messages: unknown[] = [];
    const ctx = { cwd: "/worker", sessionManager: { getSessionId: () => currentID, getSessionFile: () => "/worker/session.jsonl" } };
    await extension({ on: (name: string, handler: Function) => handlers.set(name, handler), registerTool() {}, sendMessage: (message: unknown) => messages.push(message) });
    const process = {
      emit: async (name: string) => {
        assert.ok(handlers.has(name), `missing real hook: ${name}`);
        await handlers.get(name)!({}, ctx);
      },
      setID: (id: string) => { currentID = id; },
      messages,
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
    requests, attaches, diagnostics, generations, ended, heartbeats, launch, frame, task,
    holdHeartbeat: () => { holdHeartbeat = true; },
    releaseHeartbeats: () => { holdHeartbeat = false; for (const heartbeat of heartbeats) heartbeat.respond(); },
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
      }
    },
  };
}

test("Pi delayed heartbeat rejection carries the old generation and cannot reclaim a replacement", async () => {
  const gateway = await lifecycleHarness();
  try {
    const a = await gateway.launch("real-pi");
    await a.emit("session_start");
    const first = gateway.attaches[0];
    gateway.task(first, "initial-a");
    await waitFor(() => a.messages.length === 1);
    gateway.holdHeartbeat();
    gateway.frame(first, "heartbeat", { generation: first.generation, challenge_id: "old" });
    await waitFor(() => gateway.heartbeats.length === 1);

    const b = await gateway.launch("real-pi");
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
    assert.equal(gateway.generations.get("real-pi"), replacement.generation);
    assert.equal(first.signal.aborted, true);
    assert.equal(replacement.signal.aborted, false);
    gateway.frame(replacement, "heartbeat", { generation: replacement.generation, challenge_id: "current" });
    gateway.task(replacement, "after-stale-rejection");
    await waitFor(() => gateway.heartbeats.length === 2 && b.messages.length === 2);
    assert.equal(gateway.attaches.length, 3);
    assert.equal(gateway.requests.some((path) => path.endsWith("/end")), false);
  } finally {
    await gateway.cleanup();
  }
});

test("Pi retains generations per session across explicit starts and keeps shutdown finalization", async () => {
  const gateway = await lifecycleHarness();
  try {
    const process = await gateway.launch("session-a");
    await process.emit("session_start");
    const initial = gateway.attaches[0];
    gateway.task(initial, "initial-a");
    await waitFor(() => process.messages.length === 1);

    await process.emit("session_before_switch");
    const cancelledSwitch = gateway.attaches[1];
    assert.equal(initial.signal.aborted, true);
    assert.equal(cancelledSwitch.previous, initial.generation);
    assert.equal(cancelledSwitch.generation, initial.generation);
    gateway.task(cancelledSwitch, "cancelled-switch-a");
    await waitFor(() => process.messages.length === 2);

    process.setID("session-b");
    await process.emit("session_start");
    const other = gateway.attaches[2];
    assert.equal(cancelledSwitch.signal.aborted, true);
    assert.equal(other.previous, "");
    assert.notEqual(other.generation, initial.generation);
    gateway.task(other, "initial-b");
    await waitFor(() => process.messages.length === 3);
    await process.emit("session_before_switch");
    const reconnect = gateway.attaches[3];
    assert.equal(reconnect.previous, other.generation);
    assert.equal(reconnect.generation, other.generation);

    process.setID("session-a");
    await process.emit("session_start");
    const resumed = gateway.attaches[4];
    assert.equal(reconnect.signal.aborted, true);
    assert.equal(resumed.previous, initial.generation);
    assert.equal(resumed.generation, initial.generation);
    gateway.task(resumed, "resumed-a");
    await waitFor(() => process.messages.length === 4);
    assert.equal(gateway.attaches.every((attach) => attach.accepted), true);
    assert.equal(gateway.requests.some((path) => path.endsWith("/end")), false);

    await process.emit("session_shutdown");
    assert.equal(resumed.signal.aborted, true);
    assert.equal(gateway.ended.has("session-a"), true);
    assert.equal(gateway.requests.filter((path) => path === "/api/v1/sessions/session-a/end").length, 1);
    const ended = await gateway.launch("session-a");
    const before = gateway.attaches.length;
    await ended.emit("session_start");
    assert.equal(gateway.attaches.length, before);
    assert.match(gateway.diagnostics.join("\n"), /Failed to register session: 400 session already ended/);
  } finally {
    await gateway.cleanup();
  }
});
