import { test, mock } from "bun:test";
import assert from "node:assert/strict";

mock.module("@sinclair/typebox", () => ({ Type: { Unsafe: (schema: unknown) => schema } }));
// Load after mocking the optional native dependency so the real hook boundary can run standalone.
const { default: extension } = await import("./index.ts");

// Run the actual extension hooks with a fake gateway, without a native OMP process.
test("OMP replacement shutdown only releases its own transport; switches and failures stay visible", async () => {
  const oldFetch = globalThis.fetch;
  const oldURL = process.env.AMG_URL;
  const oldToken = process.env.AMG_TOKEN_FILE;
  const oldError = console.error;
  const requests: string[] = [];
  const signals: Array<{ id: string; signal: AbortSignal }> = [];
  const diagnostics: string[] = [];
  const controllers: ReadableStreamDefaultController<Uint8Array>[] = [];
  const rejectedGenerations: string[] = [];
  let rejectRegistration = false;
  process.env.AMG_URL = "http://gateway.test";
  delete process.env.AMG_TOKEN_FILE;
  console.error = (...args) => diagnostics.push(args.join(" "));
  globalThis.fetch = (async (input, init) => {
    const path = new URL(String(input)).pathname;
    requests.push(path);
    if (path === "/api/v1/tool-schemas") return Response.json([{ name: "amg_apps", description: "Apps", inputSchema: { type: "object" } }]);
    if (path === "/api/v1/sessions") return rejectRegistration ? new Response("session already ended", { status: 400 }) : Response.json({ owner_id: "hornet" });
    if (path.endsWith("/endpoint")) {
      const signal = init!.signal!;
      const previous = new Headers(init!.headers).get("X-AMG-Endpoint-Generation");
      if (previous && previous !== `ep-${signals.length}`) {
        rejectedGenerations.push(previous);
        return new Response("endpoint generation is not current", { status: 400 });
      }
      signals.push({ id: path.split("/")[4], signal });
      return new Response(new ReadableStream({ start(controller) {
        controllers.push(controller);
        signal.addEventListener("abort", () => controller.error(new DOMException("aborted", "AbortError")), { once: true });
      } }), { headers: { "Content-Type": "text/event-stream", "X-AMG-Endpoint-Generation": `ep-${signals.length}` } });
    }
    if (path.endsWith("/endpoint/heartbeat")) return new Response("stale heartbeat", { status: 400 });
    return Response.json([]);
  }) as typeof fetch;
  const processes: Array<{ emit: (name: string) => Promise<void>; setID: (id: string) => void }> = [];
  const launch = async (initialID: string) => {
    let currentID = initialID;
    const handlers = new Map<string, Function>();
    const ctx = { cwd: "/worker", sessionManager: { getSessionId: () => currentID }, hasUI: false };
    await extension({ on: (name: string, handler: Function) => handlers.set(name, handler), registerTool() {}, getAllTools: () => [], sendMessage() {} } as any);
    const process = { emit: async (name: string) => { await handlers.get(name)?.({}, ctx); }, setID: (id: string) => { currentID = id; } };
    processes.push(process);
    return process;
  };
  try {
    const a = await launch("real-omp");
    await a.emit("session_start");
    const aSignal = signals.find((entry) => entry.id === "real-omp")!.signal;
    const b = await launch("real-omp");
    await b.emit("session_start");
    const bSignal = signals.at(-1)!.signal;
    controllers[0].enqueue(new TextEncoder().encode('event: heartbeat\ndata: {"generation":"ep-1","challenge_id":"old"}\n\n'));
    const tick = Promise.withResolvers<void>();
    setImmediate(tick.resolve);
    await tick.promise;
    assert.deepEqual(rejectedGenerations, ["ep-1"]);
    assert.equal(bSignal.aborted, false);
    await a.emit("session_shutdown");
    assert.equal(aSignal.aborted, true);
    assert.equal(bSignal.aborted, false);
    assert.equal(requests.some((path) => path.endsWith("/end")), false);
    b.setID("new-real-omp");
    await b.emit("session_switch");
    assert.equal(bSignal.aborted, true);
    assert.equal(signals.at(-1)!.id, "new-real-omp");
    rejectRegistration = true;
    const c = await launch("ended-real-omp");
    const before = signals.length;
    await c.emit("session_start");
    assert.equal(signals.length, before);
    assert.match(diagnostics.join("\n"), /Failed to register session: 400 session already ended/);
  } finally {
    for (const process of processes) await process.emit("session_shutdown");
    globalThis.fetch = oldFetch;
    console.error = oldError;
    if (oldURL === undefined) delete process.env.AMG_URL; else process.env.AMG_URL = oldURL;
    if (oldToken === undefined) delete process.env.AMG_TOKEN_FILE; else process.env.AMG_TOKEN_FILE = oldToken;
  }
});
