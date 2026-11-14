import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createEndpointOwnership, runSessionEndpoint, writeDebugLog, type EndpointFetch, type EndpointOwnership } from "./endpoint.js";

/** A 200 event-stream response that writes the given chunks and then closes. */
function streamResponse(chunks: string[], status = 200): Response {
	const encoder = new TextEncoder();
	const stream = new ReadableStream<Uint8Array>({
		start(controller) {
			for (const chunk of chunks) {
				controller.enqueue(encoder.encode(chunk));
			}
			controller.close();
		},
	});
	return new Response(stream, { status, headers: { "Content-Type": "text/event-stream" } });
}

/** A 200 event-stream response that never ends until the caller aborts. */
function hangingResponse(signal: AbortSignal): Response {
	const stream = new ReadableStream<Uint8Array>({
		start(controller) {
			signal.addEventListener(
				"abort",
				() => controller.error(new DOMException("aborted", "AbortError")),
				{ once: true },
			);
		},
	});
	return new Response(stream, { status: 200, headers: { "Content-Type": "text/event-stream" } });
}

/** An empty JSON answer, as a refused attach is written. */
function statusResponse(status: number): Response {
	return new Response("{}", { status, headers: { "Content-Type": "application/json" } });
}
/**
 * A 200 event-stream response that writes its chunks at once and then stays
 * open, like a live gateway stream, until the caller aborts. Aborting closes it
 * after the queued chunks, so the client still reads what the gateway sent
 * before the stream ended.
 */
function heldResponse(chunks: string[], signal: AbortSignal): Response {
	const encoder = new TextEncoder();
	const stream = new ReadableStream<Uint8Array>({
		start(controller) {
			for (const chunk of chunks) {
				controller.enqueue(encoder.encode(chunk));
			}
			signal.addEventListener("abort", () => controller.close(), { once: true });
		},
	});
	return new Response(stream, { status: 200, headers: { "Content-Type": "text/event-stream" } });
}

/** Read one string field from an unknown frame payload. */
function stringField(value: unknown, key: string): string {
	if (!value || typeof value !== "object") {
		return "";
	}
	const field = (value as Record<string, unknown>)[key];
	return typeof field === "string" ? field : "";
}

interface EndpointStore {
	claims: Map<string, string>;
	currentGeneration: string;
	nextGeneration: number;
	ended: boolean;
}

function endpointStore(): EndpointStore {
	return { claims: new Map(), currentGeneration: "", nextGeneration: 0, ended: false };
}

function attachOwnership(store: EndpointStore, init: RequestInit): string | undefined {
	const headers = new Headers(init.headers);
	const claim = headers.get("X-AMG-Endpoint-Claim") ?? "";
	const previous = headers.get("X-AMG-Endpoint-Generation") ?? "";
	assert.ok(claim, "every endpoint attempt carries its process claim");
	if (store.ended || (previous && previous !== store.currentGeneration)) return undefined;
	let generation = store.claims.get(claim);
	if (generation !== undefined) {
		if (generation !== store.currentGeneration) return undefined;
	} else {
		if (previous) return undefined;
		generation = `generation-${++store.nextGeneration}`;
		store.claims.set(claim, generation);
	}
	store.currentGeneration = generation;
	return generation;
}

describe("AMG session endpoint client", () => {
	it("delivers notification frames and reattaches after the stream ends", async () => {
		const controller = new AbortController();
		const received: unknown[] = [];
		let calls = 0;
		const fetchImpl: EndpointFetch = async (_url, init) => {
			calls += 1;
			if (calls === 1) {
				assert.equal(init.method, "GET");
				const headers = init.headers as Record<string, string>;
				assert.match(String(headers.Accept), /text\/event-stream/);
				assert.equal(headers["X-AMG-Session-ID"], "sess_endpoint");
				return streamResponse(['event: ready\ndata: {}\n\nevent: notification\ndata: {"event_id":"evt_1"}\n\n']);
			}
			if (calls === 2) {
				// Same session, second stream: only the new signal arrives.
				return streamResponse(['event: notification\ndata: {"event_id":"evt_2"}\n\n']);
			}
			return statusResponse(401);
		};

		const result = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "sess_endpoint",
			headers: () => ({ Authorization: "Bearer test" }),
			signal: controller.signal,
			onNotification: (notification) => received.push(notification),
			retryDelayMs: 1,
			fetchImpl,
		});

		assert.deepEqual(received, [{ event_id: "evt_1" }, { event_id: "evt_2" }]);
		assert.equal(calls, 3);
		assert.equal(result.reason, "rejected");
		assert.equal(result.status, 401);
	});

	it("stops on a 4xx answer instead of retrying", async () => {
		const controller = new AbortController();
		let calls = 0;
		const result = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "sess_forbidden",
			headers: () => ({}),
			signal: controller.signal,
			onNotification: () => assert.fail("a refused attach delivers nothing"),
			retryDelayMs: 1,
			fetchImpl: async () => {
				calls += 1;
				return statusResponse(403);
			},
		});
		assert.equal(calls, 1);
		assert.equal(result.reason, "rejected");
		assert.equal(result.status, 403);
	});

	it("retries a 5xx after the delay and re-reads the headers each attempt", async () => {
		const controller = new AbortController();
		const received: unknown[] = [];
		let calls = 0;
		let headerReads = 0;
		const result = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "sess_retry",
			headers: () => {
				headerReads += 1;
				return { Authorization: `Bearer token-${headerReads}` };
			},
			signal: controller.signal,
			onNotification: (notification) => received.push(notification),
			retryDelayMs: 1,
			fetchImpl: async (_url, init) => {
				calls += 1;
				if (calls === 1) {
					return statusResponse(502);
				}
				if (calls === 2) {
					assert.equal((init.headers as Record<string, string>).Authorization, "Bearer token-2");
					return streamResponse(['event: notification\ndata: {"event_id":"evt_retry"}\n\n']);
				}
				return statusResponse(401);
			},
		});

		assert.equal(calls, 3);
		assert.equal(headerReads, 3);
		assert.deepEqual(received, [{ event_id: "evt_retry" }]);
		assert.equal(result.reason, "rejected");
	});

	it("reassembles a notification split across response chunks", async () => {
		const controller = new AbortController();
		const received: unknown[] = [];
		const wire = 'event: notification\ndata: {"event_id":"evt_split"}\n\n';
		let calls = 0;
		await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "sess_split",
			headers: () => ({}),
			signal: controller.signal,
			onNotification: (notification) => received.push(notification),
			retryDelayMs: 1,
			fetchImpl: async () => {
				calls += 1;
				if (calls === 1) {
					return streamResponse([wire.slice(0, 5), wire.slice(5, 24), wire.slice(24)]);
				}
				return statusResponse(401);
			},
		});
		assert.deepEqual(received, [{ event_id: "evt_split" }]);
	});

	it("does nothing when the signal is already aborted", async () => {
		const controller = new AbortController();
		controller.abort("shutdown");
		let calls = 0;
		const result = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "sess_aborted",
			headers: () => ({}),
			signal: controller.signal,
			onNotification: () => assert.fail("an aborted client delivers nothing"),
			fetchImpl: async () => {
				calls += 1;
				return statusResponse(200);
			},
		});
		assert.equal(calls, 0);
		assert.equal(result.reason, "aborted");
	});

	it("stops a live stream when the caller aborts", async () => {
		const controller = new AbortController();
		let attached = false;
		const run = runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "sess_live",
			headers: () => ({}),
			signal: controller.signal,
			onNotification: () => {},
			retryDelayMs: 1,
			fetchImpl: async (_url, init) => {
				attached = true;
				return hangingResponse(init.signal as AbortSignal);
			},
		});
		// The first attempt is issued synchronously with the call and its abort
		// listener is registered as the body is built, so aborting here is the
		// deterministic version of "abort while the stream is live".
		assert.ok(attached);
		controller.abort("shutdown");
		const result = await run;
		assert.equal(result.reason, "aborted");
	});

	it("ends a stale-heartbeat attach and forwards each fresh task frame once", async () => {
		// A rejected acknowledgement says the gateway no longer holds this
		// stream's lease: nothing it receives can reach the Task's route any more.
		// The client's part of that contract is that the heartbeat reaches
		// `onHeartbeat`, the stopped attach ends at once, and the replacement
		// attach forwards each frame it receives exactly once — no replay of what
		// the departed stream already delivered.
		const acks: Array<{ generation: string; challenge_id: string }> = [];
		const taskMessages: unknown[] = [];
		const controls: unknown[] = [];
		const attempts: string[] = [];
		const secondMessage = Promise.withResolvers<void>();


		// The gateway's answer to an acknowledgement: only the outstanding
		// challenge of the current generation renews; a superseded one is a 400,
		// and the caller then replaces the attach it can no longer use.
		const acknowledge = (heartbeat: unknown, stop: AbortController): void => {
			const generation = stringField(heartbeat, "generation");
			const challenge = stringField(heartbeat, "challenge_id");
			acks.push({ generation, challenge_id: challenge });
			const current =
				generation === "ep_current" && challenge === "chal_current";
			if (!current) {
				stop.abort("heartbeat rejected");
			}
		};

		const fetchImpl: EndpointFetch = async (url, init) => {
			assert.match(url, /\/api\/v1\/sessions\/sess_task\/endpoint$/);
			// The client builds `init` itself, so these two are exactly the session
			// header it was given and the signal it must honour.
			const headers = init.headers as Record<string, string>;
			const signal = init.signal as AbortSignal;
			assert.equal(headers["X-AMG-Session-ID"], "sess_task");
			if (attempts.length === 0) {
				attempts.push("stale");
				return heldResponse(
					[
						"event: ready\ndata: {}\n\n",
						'event: heartbeat\ndata: {"generation":"ep_stale","challenge_id":"chal_stale","lease_seconds":45,"challenge_every_seconds":15}\n\n',
						'event: task_message\ndata: {"format":"amg.task.message.v1","event_id":"evt_m1","task_id":"tsk_1","from":"session.sess_parent","reply_to":"agent://@amg/tsk_1","content":"first question","data":{}}\n\n',
						'event: control\ndata: {"format":"amg.task.control.v1","task_id":"tsk_1","kind":"task_cancelled"}\n\n',
					],
					signal,
				);
			}
			attempts.push("current");
			return heldResponse(
				[
					"event: ready\ndata: {}\n\n",
					'event: heartbeat\ndata: {"generation":"ep_current","challenge_id":"chal_current","lease_seconds":45,"challenge_every_seconds":15}\n\n',
					'event: task_message\ndata: {"format":"amg.task.message.v1","event_id":"evt_m2","task_id":"tsk_1","from":"session.sess_parent","reply_to":"agent://@amg/tsk_1","content":"second question","data":{}}\n\n',
				],
				signal,
			);
		};

		const stale = new AbortController();
		const first = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "sess_task",
			headers: () => ({ Authorization: "Bearer test" }),
			signal: stale.signal,
			onNotification: () => assert.fail("no notification frame was sent"),
			onTaskMessage: (message) => taskMessages.push(message),
			onControl: (control) => controls.push(control),
			onHeartbeat: (heartbeat) => acknowledge(heartbeat, stale),
			retryDelayMs: 1,
			fetchImpl,
		});
		assert.equal(first.reason, "aborted");
		// The stale generation delivered its frames exactly once before the attach
		// was replaced, and that acknowledgement is never repeated.
		assert.deepEqual(acks, [
			{ generation: "ep_stale", challenge_id: "chal_stale" },
		]);
		assert.deepEqual(
			taskMessages.map((message) => stringField(message, "event_id")),
			["evt_m1"],
		);
		assert.equal(controls.length, 1);
		assert.equal(stringField(controls[0], "kind"), "task_cancelled");
		assert.equal(stringField(controls[0], "task_id"), "tsk_1");

		const current = new AbortController();
		const second = runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "sess_task",
			headers: () => ({ Authorization: "Bearer test" }),
			signal: current.signal,
			onNotification: () => assert.fail("no notification frame was sent"),
			onTaskMessage: (message) => {
				taskMessages.push(message);
				secondMessage.resolve();
			},
			onControl: (control) => controls.push(control),
			onHeartbeat: (heartbeat) => acknowledge(heartbeat, current),
			retryDelayMs: 1,
			fetchImpl,
		});
		// The fresh attach's frame is the awaited signal: no guessed delay.
		await secondMessage.promise;
		current.abort("shutdown");
		assert.equal((await second).reason, "aborted");
		assert.deepEqual(
			taskMessages.map((message) => stringField(message, "event_id")),
			["evt_m1", "evt_m2"],
		);
		// A control frame is a one-shot live signal: it is never replayed.
		assert.equal(controls.length, 1);
		assert.deepEqual(acks, [
			{ generation: "ep_stale", challenge_id: "chal_stale" },
			{ generation: "ep_current", challenge_id: "chal_current" },
		]);
		assert.deepEqual(attempts, ["stale", "current"]);
	});

	it("carries the last generation on reconnect and stops when replacement rejects it", async () => {
		const ownership = createEndpointOwnership();
		const attempts: string[] = [];
		const claims: string[] = [];
		const result = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "same-real-session",
			ownership,
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => {},
			retryDelayMs: 0,
			fetchImpl: async (_url, init) => {
				const headers = new Headers(init.headers);
				claims.push(headers.get("X-AMG-Endpoint-Claim") ?? "");
				attempts.push(headers.get("X-AMG-Endpoint-Generation") ?? "");
				if (attempts.length === 1) {
					const response = streamResponse(["event: ready\ndata: {}\n\n"]);
					response.headers.set("X-AMG-Endpoint-Generation", "generation-a");
					return response;
				}
				return statusResponse(400);
			},
		});
		assert.deepEqual(attempts, ["", "generation-a"]);
		assert.deepEqual(claims, [ownership.claim, ownership.claim]);
		assert.equal(ownership.generation, "generation-a");
		assert.deepEqual(result, { reason: "rejected", status: 400 });
	});

	it("retries a committed reconnect whose response was lost without losing generation ownership", async () => {
		const ownership = createEndpointOwnership();
		const attempts: string[] = [];
		const observed: string[] = [];
		const messages: string[] = [];
		const store = endpointStore();
		let loseReconnectResponse = true;
		const fetchImpl: EndpointFetch = async (url, init) => {
			assert.equal(url, "http://gw.test/api/v1/sessions/real-session/endpoint");
			const headers = new Headers(init.headers);
			assert.equal(headers.get("X-AMG-Session-ID"), "real-session");
			const previous = headers.get("X-AMG-Endpoint-Generation") ?? "";
			attempts.push(previous);
			const generation = attachOwnership(store, init);
			if (!generation) return statusResponse(400);
			if (previous && loseReconnectResponse) {
				loseReconnectResponse = false;
				throw new TypeError("response lost after reconnect committed");
			}
			const response = streamResponse(attempts.length === 1 ? [] : [
				`event: task_message\ndata: ${JSON.stringify({ event_id: `event-${attempts.length}`, content: "reachable" })}\n\n`,
			]);
			response.headers.set("X-AMG-Endpoint-Generation", generation);
			return response;
		};
		const stop = new AbortController();
		const result = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "real-session",
			ownership,
			headers: () => {
				if (ownership.generation) observed.push(ownership.generation);
				return {};
			},
			signal: stop.signal,
			onNotification: () => {},
			onTaskMessage: (message) => {
				messages.push(stringField(message, "content"));
				stop.abort();
			},
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(result, { reason: "aborted" });
		assert.deepEqual(attempts, ["", "generation-1", "generation-1"]);
		assert.deepEqual(observed, ["generation-1", "generation-1"]);
		assert.equal(ownership.generation, "generation-1");
		assert.deepEqual(messages, ["reachable"]);
		assert.equal(store.nextGeneration, 1);

		const replacementOwnership = createEndpointOwnership();
		const replacement = new AbortController();
		const replacementResult = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "real-session",
			ownership: replacementOwnership,
			headers: () => ({}),
			signal: replacement.signal,
			onNotification: () => {},
			onTaskMessage: () => replacement.abort(),
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(replacementResult, { reason: "aborted" });
		assert.equal(store.currentGeneration, "generation-2");
		const rejected = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "real-session",
			ownership,
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => {},
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(rejected, { reason: "rejected", status: 400 });
		assert.equal(store.currentGeneration, "generation-2");
		store.ended = true;
		const endedResult = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "real-session",
			ownership: replacementOwnership,
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => {},
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(endedResult, { reason: "rejected", status: 400 });
		assert.deepEqual(attempts, ["", "generation-1", "generation-1", "", "generation-1", "generation-2"]);
		assert.equal(store.nextGeneration, 2);
		assert.deepEqual([...store.claims], [
			[ownership.claim, "generation-1"],
			[replacementOwnership.claim, "generation-2"],
		]);
	});

	it("rejects a delayed initial claim after replacement, including a forced retry with no learned generation", async () => {
		const original = createEndpointOwnership();
		const replacement = createEndpointOwnership();
		const store = endpointStore();
		const committed = Promise.withResolvers<void>();
		const releaseLostResponse = Promise.withResolvers<void>();
		const attempts: Array<[string, string]> = [];
		const deliveries: string[] = [];
		let loseInitialResponse = true;
		const fetchImpl: EndpointFetch = async (_url, init) => {
			const headers = new Headers(init.headers);
			const claim = headers.get("X-AMG-Endpoint-Claim") ?? "";
			attempts.push([claim, headers.get("X-AMG-Endpoint-Generation") ?? ""]);
			const generation = attachOwnership(store, init);
			if (!generation) return statusResponse(400);
			if (claim === original.claim && loseInitialResponse) {
				loseInitialResponse = false;
				committed.resolve();
				await releaseLostResponse.promise;
				throw new TypeError("initial response lost after attach committed");
			}
			const response = streamResponse([
				'event: task_message\ndata: {"content":"replacement reachable"}\n\n',
			]);
			response.headers.set("X-AMG-Endpoint-Generation", generation);
			return response;
		};
		const originalRun = runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "same-real-session",
			ownership: original,
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => assert.fail("obsolete owner received a notification"),
			onTaskMessage: () => assert.fail("obsolete owner received a task message"),
			retryDelayMs: 0,
			fetchImpl,
		});
		await committed.promise;
		assert.equal(store.currentGeneration, "generation-1");
		assert.equal(store.claims.get(original.claim), "generation-1");
		assert.equal(original.generation, "");

		const deliverToReplacement = async (): Promise<void> => {
			const stop = new AbortController();
			const result = await runSessionEndpoint({
				gatewayUrl: "http://gw.test",
				sessionId: "same-real-session",
				ownership: replacement,
				headers: () => ({}),
				signal: stop.signal,
				onNotification: () => assert.fail("no notification frame was sent"),
				onTaskMessage: (message) => {
					deliveries.push(stringField(message, "content"));
					stop.abort();
				},
				retryDelayMs: 0,
				fetchImpl,
			});
			assert.deepEqual(result, { reason: "aborted" });
			assert.equal(replacement.generation, "generation-2");
		};
		await deliverToReplacement();
		assert.equal(store.currentGeneration, "generation-2");
		releaseLostResponse.resolve();
		assert.deepEqual(await originalRun, { reason: "rejected", status: 400 });
		assert.equal(original.generation, "");
		assert.equal(store.currentGeneration, "generation-2");

		const forcedRetry = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "same-real-session",
			ownership: original,
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => assert.fail("obsolete retry received a notification"),
			onTaskMessage: () => assert.fail("obsolete retry received a task message"),
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(forcedRetry, { reason: "rejected", status: 400 });
		assert.equal(original.generation, "");
		assert.equal(store.currentGeneration, "generation-2");
		await deliverToReplacement();
		assert.deepEqual(deliveries, ["replacement reachable", "replacement reachable"]);
		assert.deepEqual(attempts, [
			[original.claim, ""],
			[replacement.claim, ""],
			[original.claim, ""],
			[original.claim, ""],
			[replacement.claim, "generation-2"],
		]);
		assert.equal(store.nextGeneration, 2);
		assert.deepEqual([...store.claims], [
			[original.claim, "generation-1"],
			[replacement.claim, "generation-2"],
		]);
	});

	it("recovers an initial lost response after gateway restart and retains the learned ownership on another run", async () => {
		const ownership = createEndpointOwnership();
		let store = endpointStore();
		const attempts: Array<[string, string]> = [];
		const messages: string[] = [];
		const fetchImpl: EndpointFetch = async (_url, init) => {
			const headers = new Headers(init.headers);
			attempts.push([
				headers.get("X-AMG-Endpoint-Claim") ?? "",
				headers.get("X-AMG-Endpoint-Generation") ?? "",
			]);
			const generation = attachOwnership(store, init);
			if (!generation) return statusResponse(400);
			if (attempts.length === 1) {
				const persisted = JSON.stringify({ ...store, claims: [...store.claims] });
				const restored = JSON.parse(persisted) as Omit<EndpointStore, "claims"> & {
					claims: Array<[string, string]>;
				};
				store = { ...restored, claims: new Map(restored.claims) };
				throw new TypeError("gateway restarted after initial attach committed");
			}
			const response = streamResponse(['event: task_message\ndata: {"content":"reachable after restart"}\n\n']);
			response.headers.set("X-AMG-Endpoint-Generation", generation);
			return response;
		};
		const reconnect = async (): Promise<void> => {
			const stop = new AbortController();
			const result = await runSessionEndpoint({
				gatewayUrl: "http://gw.test",
				sessionId: "surviving-process",
				ownership,
				headers: () => ({}),
				signal: stop.signal,
				onNotification: () => {},
				onTaskMessage: (message) => {
					messages.push(stringField(message, "content"));
					stop.abort();
				},
				retryDelayMs: 0,
				fetchImpl,
			});
			assert.deepEqual(result, { reason: "aborted" });
			assert.equal(ownership.generation, "generation-1");
		};
		await reconnect();
		const unknownOwnership = { ...createEndpointOwnership(), generation: ownership.generation };
		const unknownResult = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "surviving-process",
			ownership: unknownOwnership,
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => assert.fail("an unknown claim cannot adopt a generation"),
			onTaskMessage: () => assert.fail("an unknown claim cannot receive task messages"),
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(unknownResult, { reason: "rejected", status: 400 });
		assert.equal(store.claims.has(unknownOwnership.claim), false);
		await reconnect();
		assert.deepEqual(attempts, [
			[ownership.claim, ""],
			[ownership.claim, ""],
			[unknownOwnership.claim, "generation-1"],
			[ownership.claim, "generation-1"],
		]);
		assert.deepEqual(messages, ["reachable after restart", "reachable after restart"]);
		assert.equal(store.currentGeneration, "generation-1");
		assert.equal(store.nextGeneration, 1);
		assert.deepEqual([...store.claims], [[ownership.claim, "generation-1"]]);
	});

	it("cancels a late successful response after abort without mutating ownership or delivering frames", async () => {
		const ownership: EndpointOwnership = createEndpointOwnership();
		const before = { ...ownership };
		const stop = new AbortController();
		const pendingResponse = Promise.withResolvers<Response>();
		let calls = 0;
		let cancelled = false;
		const delivered: unknown[] = [];
		const run = runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "aborted-process",
			ownership,
			headers: () => ({}),
			signal: stop.signal,
			onNotification: (frame) => delivered.push(frame),
			onTaskMessage: (frame) => delivered.push(frame),
			onControl: (frame) => delivered.push(frame),
			onHeartbeat: (frame) => delivered.push(frame),
			retryDelayMs: 0,
			fetchImpl: async (_url, init) => {
				calls += 1;
				assert.equal(new Headers(init.headers).get("X-AMG-Endpoint-Claim"), ownership.claim);
				return pendingResponse.promise;
			},
		});
		assert.equal(calls, 1);
		stop.abort("transport stopped before response arrived");
		const encoder = new TextEncoder();
		const body = new ReadableStream<Uint8Array>({
			start(controller) {
				for (const event of ["notification", "task_message", "control", "heartbeat"]) {
					controller.enqueue(encoder.encode(`event: ${event}\ndata: {}\n\n`));
				}
			},
			cancel() {
				cancelled = true;
			},
		});
		pendingResponse.resolve(new Response(body, {
			status: 200,
			headers: {
				"Content-Type": "text/event-stream",
				"X-AMG-Endpoint-Generation": "generation-late",
			},
		}));
		assert.deepEqual(await run, { reason: "aborted" });
		assert.deepEqual(ownership, before);
		assert.deepEqual(delivered, []);
		assert.equal(cancelled, true);
		assert.equal(calls, 1);
	});

	it("targets the session endpoint path and encodes the session id", async () => {
		const controller = new AbortController();
		let requested = "";
		let calls = 0;
		await runSessionEndpoint({
			gatewayUrl: "http://gw.test/base",
			sessionId: "sess/odd id",
			headers: () => ({}),
			signal: controller.signal,
			onNotification: () => {},
			retryDelayMs: 1,
			fetchImpl: async (url) => {
				calls += 1;
				requested = url;
				return statusResponse(400);
			},
		});
		assert.equal(calls, 1);
		assert.equal(requested, "http://gw.test/base/api/v1/sessions/sess%2Fodd%20id/endpoint");
	});
});

describe("receiver file debug logging", () => {
	function withDebugFile(file: string | undefined, run: () => void): void {
		const previous = process.env.AMG_DEBUG_LOG_FILE;
		try {
			if (file === undefined) delete process.env.AMG_DEBUG_LOG_FILE;
			else process.env.AMG_DEBUG_LOG_FILE = file;
			run();
		} finally {
			if (previous === undefined) delete process.env.AMG_DEBUG_LOG_FILE;
			else process.env.AMG_DEBUG_LOG_FILE = previous;
		}
	}

	function assertTerminalSilent(run: () => void): void {
		const log = console.log;
		const error = console.error;
		const output: unknown[][] = [];
		try {
			console.log = (...args: unknown[]) => { output.push(args); };
			console.error = (...args: unknown[]) => { output.push(args); };
			run();
			assert.deepEqual(output, []);
		} finally {
			console.log = log;
			console.error = error;
		}
	}

	it("is silent by default and with an empty file setting", () => {
		for (const file of [undefined, "", "   "]) {
			withDebugFile(file, () => assertTerminalSilent(() => writeDebugLog("notification sent")));
		}
	});

	it("appends private JSONL records only when explicitly enabled", () => {
		const dir = mkdtempSync(join(tmpdir(), "amg-debug-"));
		const file = join(dir, "nested", "receiver.jsonl");
		try {
			withDebugFile(file, () => assertTerminalSilent(() => {
				writeDebugLog("[AMG] notification sent");
				writeDebugLog("[AMG-Pi] reconnect\nnext attempt");
			}));
			const records = readFileSync(file, "utf8").trimEnd().split("\n").map((line) => JSON.parse(line));
			assert.deepEqual(records.map((record) => record.message), ["[AMG] notification sent", "[AMG-Pi] reconnect\nnext attempt"]);
			assert.ok(records.every((record) => !Number.isNaN(Date.parse(record.timestamp))));
			if (process.platform !== "win32") {
				assert.equal(statSync(file).mode & 0o777, 0o600);
				assert.equal(statSync(join(dir, "nested")).mode & 0o777, 0o700);
			}
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});

	it("does not throw or fall back to the terminal when the sink is unwritable", () => {
		const dir = mkdtempSync(join(tmpdir(), "amg-debug-failure-"));
		try {
			withDebugFile(dir, () => assertTerminalSilent(() => {
				assert.doesNotThrow(() => writeDebugLog("notification delivery continues"));
			}));
		} finally {
			rmSync(dir, { recursive: true, force: true });
		}
	});
});
