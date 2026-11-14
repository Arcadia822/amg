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
  claim: string;
  previous: string;
  generation: string;
  signal: AbortSignal;
  accepted: boolean;
  controller?: ReadableStreamDefaultController<Uint8Array>;
};

type EndRequest = {
  id: string;
  sessionId: string;
  claim: string;
  generation: string;
  accepted: boolean;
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
  const claimReceipts = new Map<string, string>();
  const receiptKey = (id: string, claim: string) => JSON.stringify([id, claim]);
  const ends: EndRequest[] = [];
  const lostResponses: Array<{ attach: Attach; lose: () => void }> = [];
  const ended = new Set<string>();
  const registered = new Set<string>();
  const heartbeats: Array<{ generation: string; respond: () => void }> = [];
  let nextGeneration = 0;
  let holdHeartbeat = false;
  let holdNextAttachResponse = false;
  let nextAttachFailure: "fetch-reject" | "abort-before-commit" | undefined;
  process.env.AMG_URL = "http://gateway.test";
  delete process.env.AMG_TOKEN_FILE;
  console.error = (...args) => diagnostics.push(args.join(" "));
  globalThis.fetch = (async (input, init) => {
    const path = new URL(String(input)).pathname;
    requests.push(path);
    if (path === "/api/v1/tool-schemas") return Response.json([{ name: "amg_apps", description: "Apps", inputSchema: { type: "object" } }]);
    if (path === "/api/v1/sessions") {
      const { id } = JSON.parse(String(init!.body));
      if (ended.has(id)) return new Response("session already ended", { status: 400 });
      registered.add(id);
      return Response.json({ owner_id: "hornet" });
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
      const previous = headers.get("X-AMG-Endpoint-Generation") ?? "";
      const claim = headers.get("X-AMG-Endpoint-Claim") ?? "";
      if (nextAttachFailure) {
        const failure = nextAttachFailure;
        nextAttachFailure = undefined;
        attaches.push({ id, claim, previous, generation: "", signal, accepted: false });
        if (failure === "fetch-reject") throw new TypeError("attach fetch failed before Core");
        const pending = Promise.withResolvers<Response>();
        const abort = () => pending.reject(new DOMException("aborted before ownership commit", "AbortError"));
        if (signal.aborted) abort();
        else signal.addEventListener("abort", abort, { once: true });
        return pending.promise;
      }
      const receipt = claimReceipts.get(receiptKey(id, claim));
      const current = generations.get(id);
      const accepted = !ended.has(id) && headers.get("X-AMG-Session-ID") === id && claim !== "" &&
        claim.length <= 128 && (!previous || previous === current) &&
        (receipt ? receipt === current : !previous);
      const generation = accepted ? receipt || `ep-${++nextGeneration}` : receipt || current || "";
      const attach: Attach = { id, claim, previous, generation, signal, accepted };
      attaches.push(attach);
      if (!accepted) return new Response("endpoint ownership is not current", { status: 400 });
      claimReceipts.set(receiptKey(id, claim), generation);
      generations.set(id, generation);
      if (holdNextAttachResponse) {
        holdNextAttachResponse = false;
        const pending = Promise.withResolvers<Response>();
        lostResponses.push({ attach, lose: () => pending.reject(new TypeError("initial attach response lost")) });
        return pending.promise;
      }
      return new Response(new ReadableStream<Uint8Array>({ start(controller) {
        attach.controller = controller;
        signal.addEventListener("abort", () => controller.error(new DOMException("aborted", "AbortError")), { once: true });
      } }), { headers: { "Content-Type": "text/event-stream", "X-AMG-Endpoint-Generation": generation } });
    }
    if (path.endsWith("/end")) {
      const headers = new Headers(init!.headers);
      const sessionId = headers.get("X-AMG-Session-ID") ?? "";
      const claim = headers.get("X-AMG-Endpoint-Claim") ?? "";
      const generation = headers.get("X-AMG-Endpoint-Generation") ?? "";
      const receipt = claimReceipts.get(receiptKey(id, claim));
      const current = generations.get(id);
      const accepted = registered.has(id) && !ended.has(id) && sessionId === id && (claim !== "" || generation !== "") &&
        (!claim || (!current && !generation) || (receipt !== undefined && receipt === current)) &&
        (!generation || generation === current);
      ends.push({ id, sessionId, claim, generation, accepted });
      if (!accepted) return new Response("endpoint ownership is not current", { status: 400 });
      ended.add(id);
      return Response.json({ ok: true });
    }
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
    assert.equal(attach.signal.aborted, false, "cannot deliver to an aborted stream");
    assert.equal(generations.get(attach.id), attach.generation, "cannot deliver to a stale owner");
    assert.equal(ended.has(attach.id), false, "cannot deliver to an ended session");
    attach.controller.enqueue(new TextEncoder().encode(`event: ${event}\ndata: ${JSON.stringify(value)}\n\n`));
  };
  const task = (attach: Attach, eventID: string) => frame(attach, "task_message", {
    event_id: eventID, task_id: "task-1", content: eventID, from: "caller", reply_to: "agent://@amg/task-1",
  });
  return {
    requests, attaches, diagnostics, generations, ended, ends, heartbeats, lostResponses, launch, frame, task,
    generationForClaim: (id: string, claim: string) => claimReceipts.get(receiptKey(id, claim)),
    holdNextAttachResponse: () => { holdNextAttachResponse = true; },
    failNextAttach: (mode: "fetch-reject" | "abort-before-commit") => { nextAttachFailure = mode; },
    holdHeartbeat: () => { holdHeartbeat = true; },
    releaseHeartbeats: () => { holdHeartbeat = false; for (const heartbeat of heartbeats) heartbeat.respond(); },
    async cleanup() {
      try {
        for (const process of processes) await process.emit("session_shutdown");
        for (const heartbeat of heartbeats) heartbeat.respond();
        for (const response of lostResponses) response.lose();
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
    assert.ok(first.claim, "initial attach must carry a claim before learning a generation");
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
    assert.notEqual(first.claim, replacement.claim);
    assert.equal(gateway.attaches.length, 2, "heartbeat response must still be pending during replacement");
    gateway.releaseHeartbeats();
    await waitFor(() => gateway.attaches.length === 3);
    const refused = gateway.attaches[2];
    assert.equal(refused.previous, first.generation);
    assert.equal(refused.claim, first.claim);
    assert.equal(refused.accepted, false);
    assert.equal(gateway.generations.get("real-pi"), replacement.generation);
    assert.equal(first.signal.aborted, true);
    assert.equal(replacement.signal.aborted, false);
    gateway.frame(replacement, "heartbeat", { generation: replacement.generation, challenge_id: "current" });
    gateway.task(replacement, "after-stale-rejection");
    await waitFor(() => gateway.heartbeats.length === 2 && b.messages.length === 2);
    assert.equal(gateway.attaches.length, 3);
    assert.equal(gateway.requests.some((path) => path.endsWith("/end")), false);
    await a.emit("session_shutdown");
    assert.deepEqual(gateway.ends.at(-1), {
      id: "real-pi", sessionId: "real-pi", claim: first.claim, generation: first.generation, accepted: false,
    });
    assert.equal(gateway.ended.has("real-pi"), false);
    assert.match(gateway.diagnostics.join("\n"), /Failed to report session end: 400 endpoint ownership is not current/);
    gateway.task(replacement, "after-stale-shutdown");
    await waitFor(() => b.messages.length === 3);
    await b.emit("session_shutdown");
    assert.deepEqual(gateway.ends.at(-1), {
      id: "real-pi", sessionId: "real-pi", claim: replacement.claim, generation: replacement.generation, accepted: true,
    });
    assert.equal(gateway.ended.has("real-pi"), true);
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
    assert.equal(cancelledSwitch.claim, initial.claim);
    assert.equal(cancelledSwitch.generation, initial.generation);
    gateway.task(cancelledSwitch, "cancelled-switch-a");
    await waitFor(() => process.messages.length === 2);

    process.setID("session-b");
    await process.emit("session_start");
    const other = gateway.attaches[2];
    assert.equal(cancelledSwitch.signal.aborted, true);
    assert.equal(other.previous, "");
    assert.notEqual(other.claim, initial.claim);
    assert.notEqual(other.generation, initial.generation);
    gateway.task(other, "initial-b");
    await waitFor(() => process.messages.length === 3);
    await process.emit("session_before_switch");
    const reconnect = gateway.attaches[3];
    assert.equal(reconnect.previous, other.generation);
    assert.equal(reconnect.generation, other.generation);
    assert.equal(reconnect.claim, other.claim);

    process.setID("session-a");
    await process.emit("session_start");
    const resumed = gateway.attaches[4];
    assert.equal(reconnect.signal.aborted, true);
    assert.equal(resumed.previous, initial.generation);
    assert.equal(resumed.generation, initial.generation);
    assert.equal(resumed.claim, initial.claim);
    gateway.task(resumed, "resumed-a");
    await waitFor(() => process.messages.length === 4);
    assert.equal(gateway.attaches.every((attach) => attach.accepted), true);
    assert.equal(gateway.requests.some((path) => path.endsWith("/end")), false);

    await process.emit("session_shutdown");
    assert.equal(resumed.signal.aborted, true);
    assert.equal(gateway.ended.has("session-a"), true);
    assert.equal(gateway.requests.filter((path) => path === "/api/v1/sessions/session-a/end").length, 1);
    assert.deepEqual(gateway.ends.at(-1), {
      id: "session-a", sessionId: "session-a", claim: initial.claim, generation: initial.generation, accepted: true,
    });
    const ended = await gateway.launch("session-a");
    const before = gateway.attaches.length;
    await ended.emit("session_start");
    assert.equal(gateway.attaches.length, before);
    assert.match(gateway.diagnostics.join("\n"), /Failed to register session: 400 session already ended/);
  } finally {
    await gateway.cleanup();
  }
});

test("Pi retains a lost initial claim when a forced retry follows a replacement", async () => {
  const gateway = await lifecycleHarness();
  try {
    gateway.holdNextAttachResponse();
    const a = await gateway.launch("lost-pi");
    await a.emit("session_start");
    const initial = gateway.attaches[0];
    assert.equal(initial.accepted, true);
    assert.ok(initial.claim);
    assert.equal(initial.previous, "");
    assert.equal(initial.controller, undefined, "A must not learn its committed generation");
    assert.equal(gateway.generationForClaim("lost-pi", initial.claim), initial.generation);

    const b = await gateway.launch("lost-pi");
    await b.emit("session_start");
    const replacement = gateway.attaches[1];
    assert.notEqual(replacement.claim, initial.claim);
    assert.notEqual(replacement.generation, initial.generation);
    gateway.task(replacement, "replacement-before-retry");
    await waitFor(() => b.messages.length === 1);

    gateway.lostResponses[0].lose();
    await nextTurn();
    await a.emit("session_before_switch");
    await waitFor(() => gateway.attaches.length === 3);
    const refused = gateway.attaches[2];
    assert.equal(initial.signal.aborted, true);
    assert.equal(refused.claim, initial.claim);
    assert.equal(refused.previous, "");
    assert.equal(refused.accepted, false);
    assert.equal(gateway.generationForClaim("lost-pi", initial.claim), initial.generation);
    assert.equal(gateway.generations.get("lost-pi"), replacement.generation);
    assert.equal(replacement.signal.aborted, false);
    await waitFor(() => gateway.diagnostics.some((line) => line.includes("notification endpoint rejected (400)")));

    await a.emit("session_shutdown");
    assert.deepEqual(gateway.ends.at(-1), {
      id: "lost-pi", sessionId: "lost-pi", claim: initial.claim, generation: "", accepted: false,
    });
    assert.equal(gateway.ended.has("lost-pi"), false);
    assert.match(gateway.diagnostics.join("\n"), /Failed to report session end: 400 endpoint ownership is not current/);
    gateway.task(replacement, "replacement-after-stale-end");
    await waitFor(() => b.messages.length === 2);

    await b.emit("session_before_switch");
    const reconnect = gateway.attaches[3];
    assert.equal(reconnect.accepted, true);
    assert.equal(reconnect.claim, replacement.claim);
    assert.equal(reconnect.previous, replacement.generation);
    assert.equal(reconnect.generation, replacement.generation);
    gateway.task(reconnect, "replacement-after-reconnect");
    await waitFor(() => b.messages.length === 3);
    assert.equal(a.messages.length, 0);
    await b.emit("session_shutdown");
    assert.equal(gateway.ends.at(-1)?.accepted, true);
    assert.equal(gateway.ended.has("lost-pi"), true);
  } finally {
    await gateway.cleanup();
  }
});

test("Pi can end its committed claim before the initial response supplies a generation", async () => {
  const gateway = await lifecycleHarness();
  try {
    gateway.holdNextAttachResponse();
    const process = await gateway.launch("unlearned-pi");
    await process.emit("session_start");
    const initial = gateway.attaches[0];
    assert.equal(initial.controller, undefined);
    assert.equal(gateway.generationForClaim("unlearned-pi", initial.claim), initial.generation);
    await process.emit("session_shutdown");
    assert.equal(initial.signal.aborted, true);
    assert.deepEqual(gateway.ends.at(-1), {
      id: "unlearned-pi", sessionId: "unlearned-pi", claim: initial.claim, generation: "", accepted: true,
    });
    assert.equal(gateway.ended.has("unlearned-pi"), true);
    gateway.lostResponses[0].lose();
    await nextTurn();
    assert.equal(gateway.attaches.length, 1, "an obsolete failed attempt must not reconnect after shutdown");
    assert.equal(gateway.diagnostics.length, 0);
  } finally {
    await gateway.cleanup();
  }
});

for (const mode of ["fetch-reject", "abort-before-commit"] as const) {
  test(`Pi shutdown ends a registered never-owned session after ${mode}`, async () => {
    const gateway = await lifecycleHarness();
    try {
      const process = await gateway.launch("never-owned");
      gateway.failNextAttach(mode);
      await process.emit("session_start");
      await waitFor(() => gateway.attaches.length === 1);
      const first = gateway.attaches[0];
      assert.equal(first.id, "never-owned");
      assert.notEqual(first.claim, "");
      assert.equal(first.previous, "");
      assert.equal(first.accepted, false);
      assert.equal(first.generation, "");
      assert.equal(gateway.generationForClaim(first.id, first.claim), undefined);
      assert.equal(gateway.generations.has(first.id), false);

      await process.emit("session_shutdown");
      await nextTurn();
      assert.equal(first.signal.aborted, true);
      assert.deepEqual(gateway.ends, [{
        id: first.id, sessionId: first.id, claim: first.claim, generation: "", accepted: true,
      }]);
      assert.equal(gateway.ended.has(first.id), true);
      assert.equal(gateway.generationForClaim(first.id, first.claim), undefined);
      assert.equal(gateway.generations.has(first.id), false);
      assert.doesNotMatch(gateway.diagnostics.join("\n"), /Failed to report session end/);
    } finally {
      await gateway.cleanup();
    }
  });

  test(`Pi old uncommitted claim cannot end a replacement owner after ${mode}`, async () => {
    const gateway = await lifecycleHarness();
    try {
      const a = await gateway.launch("replacement-owned");
      gateway.failNextAttach(mode);
      await a.emit("session_start");
      await waitFor(() => gateway.attaches.length === 1);
      const first = gateway.attaches[0];
      assert.notEqual(first.claim, "");
      assert.equal(first.previous, "");
      assert.equal(first.accepted, false);
      assert.equal(first.generation, "");
      assert.equal(gateway.generationForClaim(first.id, first.claim), undefined);
      assert.equal(gateway.generations.has(first.id), false);

      const b = await gateway.launch(first.id);
      await b.emit("session_start");
      await waitFor(() => gateway.attaches.length === 2);
      const replacement = gateway.attaches[1];
      assert.equal(replacement.accepted, true);
      assert.notEqual(replacement.claim, first.claim);
      assert.notEqual(replacement.generation, "");
      assert.equal(gateway.generationForClaim(first.id, replacement.claim), replacement.generation);
      gateway.task(replacement, "before-old-shutdown");
      await waitFor(() => b.messages.length === 1);

      await a.emit("session_shutdown");
      await nextTurn();
      assert.equal(first.signal.aborted, true);
      assert.deepEqual(gateway.ends, [{
        id: first.id, sessionId: first.id, claim: first.claim, generation: "", accepted: false,
      }]);
      assert.equal(gateway.ended.has(first.id), false);
      assert.equal(gateway.generations.get(first.id), replacement.generation);
      assert.equal(gateway.generationForClaim(first.id, first.claim), undefined);
      assert.equal(replacement.signal.aborted, false);
      assert.match(gateway.diagnostics.join("\n"), /Failed to report session end: 400 endpoint ownership is not current/);
      gateway.task(replacement, "after-old-shutdown");
      await waitFor(() => b.messages.length === 2);
      assert.equal(a.messages.length, 0);

      const refusals = gateway.diagnostics.filter((entry) => entry.includes("Failed to report session end")).length;
      await b.emit("session_shutdown");
      assert.equal(replacement.signal.aborted, true);
      assert.equal(gateway.ended.has(first.id), true);
      assert.deepEqual(gateway.ends.at(-1), {
        id: first.id, sessionId: first.id, claim: replacement.claim, generation: replacement.generation, accepted: true,
      });
      assert.equal(gateway.ends.length, 2);
      assert.equal(gateway.diagnostics.filter((entry) => entry.includes("Failed to report session end")).length, refusals);
    } finally {
      await gateway.cleanup();
    }
  });
}

test("Pi notification hints appear only when the summary needs the full event", async () => {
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
