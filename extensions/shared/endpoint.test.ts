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
