import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { runSessionEndpoint, type EndpointFetch } from "./endpoint.js";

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
		const attempts: string[] = [];
		const result = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "same-real-session",
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => {},
			retryDelayMs: 0,
			fetchImpl: async (_url, init) => {
				attempts.push(new Headers(init.headers).get("X-AMG-Endpoint-Generation") ?? "");
				if (attempts.length === 1) {
					const response = streamResponse(["event: ready\ndata: {}\n\n"]);
					response.headers.set("X-AMG-Endpoint-Generation", "generation-a");
					return response;
				}
				return statusResponse(400);
			},
		});
		assert.deepEqual(attempts, ["", "generation-a"]);
		assert.deepEqual(result, { reason: "rejected", status: 400 });
	});

	it("retries a committed reconnect whose response was lost without losing generation ownership", async () => {
		const attempts: string[] = [];
		const observed: string[] = [];
		const messages: string[] = [];
		let currentGeneration = "";
		let nextGeneration = 0;
		let loseReconnectResponse = true;
		let ended = false;
		const fetchImpl: EndpointFetch = async (url, init) => {
			assert.equal(url, "http://gw.test/api/v1/sessions/real-session/endpoint");
			const headers = new Headers(init.headers);
			assert.equal(headers.get("X-AMG-Session-ID"), "real-session");
			const previous = headers.get("X-AMG-Endpoint-Generation") ?? "";
			attempts.push(previous);
			if (ended || (previous && previous !== currentGeneration)) return statusResponse(400);
			currentGeneration = previous || `generation-${++nextGeneration}`;
			if (previous && loseReconnectResponse) {
				loseReconnectResponse = false;
				throw new TypeError("response lost after reconnect committed");
			}
			const response = streamResponse(attempts.length === 1 ? [] : [
				`event: task_message\ndata: ${JSON.stringify({ event_id: `event-${attempts.length}`, content: "reachable" })}\n\n`,
			]);
			response.headers.set("X-AMG-Endpoint-Generation", currentGeneration);
			return response;
		};
		const stop = new AbortController();
		const result = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "real-session",
			headers: () => ({}),
			signal: stop.signal,
			onNotification: () => {},
			onGeneration: (generation) => observed.push(generation),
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
		assert.deepEqual(messages, ["reachable"]);
		assert.equal(nextGeneration, 1);

		const replacement = new AbortController();
		const replacementResult = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "real-session",
			headers: () => ({}),
			signal: replacement.signal,
			onNotification: () => {},
			onTaskMessage: () => replacement.abort(),
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(replacementResult, { reason: "aborted" });
		assert.equal(currentGeneration, "generation-2");
		const rejected = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "real-session",
			previousGeneration: "generation-1",
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => {},
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(rejected, { reason: "rejected", status: 400 });
		assert.equal(currentGeneration, "generation-2");
		ended = true;
		const endedResult = await runSessionEndpoint({
			gatewayUrl: "http://gw.test",
			sessionId: "real-session",
			previousGeneration: "generation-2",
			headers: () => ({}),
			signal: new AbortController().signal,
			onNotification: () => {},
			retryDelayMs: 0,
			fetchImpl,
		});
		assert.deepEqual(endedResult, { reason: "rejected", status: 400 });
		assert.deepEqual(attempts, ["", "generation-1", "generation-1", "", "generation-1", "generation-2"]);
		assert.equal(nextGeneration, 2);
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
