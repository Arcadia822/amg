import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import assert from "node:assert/strict";
import {
	fetchToolSpecs,
	TOOL_SCHEMA_ATTEMPTS,
	TOOL_SCHEMA_TIMEOUT_MS,
	type ToolSchemaFetch,
} from "./tool_specs.js";

const SPEC = {
	name: "amg_apps",
	description: "List apps",
	inputSchema: { type: "object" },
};
const URL = "http://amg.invalid/api/v1/tool-schemas";

function jsonResponse(body: unknown, status = 200): Response {
	return new Response(JSON.stringify(body), {
		status,
		headers: { "Content-Type": "application/json" },
	});
}

/** Test seam: a signal that never fires, so no real timer runs in this suite. */
function liveSignal(): AbortSignal {
	return new AbortController().signal;
}

function noSleep(): Promise<void> {
	return Promise.resolve();
}

describe("fetchToolSpecs", () => {
	it("waits for a slow answer with the shipped timeout", async () => {
		// A private/tailnet gateway can take seconds to answer schema discovery.
		// The gate stands in for that answer: it cannot arrive before discovery
		// has committed to waiting, and the timeout passed to the signal must be
		// the shipped 15s bound rather than the old 1.5s one.
		const seenTimeouts: number[] = [];
		const { promise: answer, resolve: sendAnswer } = Promise.withResolvers<Response>();
		const { promise: requested, resolve: markRequested } = Promise.withResolvers<void>();
		let calls = 0;
		const fetchImpl: ToolSchemaFetch = () => {
			calls += 1;
			markRequested();
			return answer;
		};
		const discovery = fetchToolSpecs(URL, {
			fetchImpl,
			sleep: noSleep,
			timeoutSignal: (ms) => {
				seenTimeouts.push(ms);
				return liveSignal();
			},
		});

		await requested;
		assert.equal(calls, 1);
		assert.deepEqual(seenTimeouts, [15_000]);
		assert.equal(TOOL_SCHEMA_TIMEOUT_MS, 15_000);

		sendAnswer(jsonResponse([SPEC]));
		assert.deepEqual(await discovery, [SPEC]);
	});

	it("retries one transient 502 and keeps the successful answer", async () => {
		let calls = 0;
		const fetchImpl: ToolSchemaFetch = async () => {
			calls += 1;
			return calls === 1 ? jsonResponse({}, 502) : jsonResponse([SPEC]);
		};
		const specs = await fetchToolSpecs(URL, {
			fetchImpl,
			sleep: noSleep,
			timeoutSignal: liveSignal,
		});
		assert.equal(calls, 2);
		assert.deepEqual(specs, [SPEC]);
	});

	it("retries an aborted attempt and stops after the bounded attempts", async () => {
		const controllers: AbortController[] = [];
		const { promise: answer, resolve: sendAnswer } = Promise.withResolvers<Response>();
		const { promise: retried, resolve: markRetried } = Promise.withResolvers<void>();
		let calls = 0;
		const fetchImpl: ToolSchemaFetch = (_url, init) => {
			calls += 1;
			const { promise, reject } = Promise.withResolvers<Response>();
			init.signal?.addEventListener(
				"abort",
				() => reject(new DOMException("The operation timed out.", "TimeoutError")),
				{ once: true },
			);
			if (calls === 2) {
				markRetried();
				return answer;
			}
			return promise;
		};
		const discovery = fetchToolSpecs(URL, {
			fetchImpl,
			sleep: noSleep,
			timeoutSignal: () => {
				const controller = new AbortController();
				controllers.push(controller);
				return controller.signal;
			},
		});

		controllers[0].abort();
		await retried;
		sendAnswer(jsonResponse([SPEC]));
		assert.deepEqual(await discovery, [SPEC]);
		assert.equal(calls, TOOL_SCHEMA_ATTEMPTS);
	});

	it("does not retry a 4xx decision or an empty schema list", async () => {
		let calls = 0;
		await assert.rejects(
			fetchToolSpecs(URL, {
				fetchImpl: async () => {
					calls += 1;
					return jsonResponse({}, 404);
				},
				sleep: noSleep,
				timeoutSignal: liveSignal,
			}),
			/HTTP 404/,
		);
		assert.equal(calls, 1);

		let emptyCalls = 0;
		await assert.rejects(
			fetchToolSpecs(URL, {
				fetchImpl: async () => {
					emptyCalls += 1;
					return jsonResponse([]);
				},
				sleep: noSleep,
				timeoutSignal: liveSignal,
			}),
			/no tool definitions/,
		);
		assert.equal(emptyCalls, 1);
	});

	it("revalidates a cached catalog by ETag instead of re-downloading it", async () => {
		const dir = mkdtempSync(join(tmpdir(), "amg-schemas-"));
		const cachePath = join(dir, "tool-schemas.json");
		const seen: Array<Record<string, string> | undefined> = [];

		let call = 0;
		const fetchImpl: ToolSchemaFetch = async (_url, init) => {
			call += 1;
			seen.push(init.headers as Record<string, string> | undefined);
			if (call === 1) {
				return new Response(JSON.stringify([SPEC]), {
					status: 200,
					headers: { "Content-Type": "application/json", ETag: '"v1"' },
				});
			}
			return new Response(null, { status: 304 });
		};

		const first = await fetchToolSpecs(URL, {
			fetchImpl,
			sleep: noSleep,
			timeoutSignal: liveSignal,
			cachePath,
		});
		assert.deepEqual(first, [SPEC]);
		assert.equal(seen[0]?.["If-None-Match"], undefined);

		const second = await fetchToolSpecs(URL, {
			fetchImpl,
			sleep: noSleep,
			timeoutSignal: liveSignal,
			cachePath,
		});
		assert.deepEqual(second, [SPEC]);
		assert.equal(seen[1]?.["If-None-Match"], '"v1"');
		assert.equal(call, 2);

		rmSync(dir, { recursive: true, force: true });
	});

	it("serves the cached catalog when the link is down, and only on request", async () => {
		const dir = mkdtempSync(join(tmpdir(), "amg-schemas-"));
		const cachePath = join(dir, "tool-schemas.json");
		const offline: ToolSchemaFetch = async () => {
			throw new Error("fetch failed");
		};

		await fetchToolSpecs(URL, {
			fetchImpl: async () =>
				new Response(JSON.stringify([SPEC]), {
					status: 200,
					headers: { "Content-Type": "application/json", ETag: '"v1"' },
				}),
			sleep: noSleep,
			timeoutSignal: liveSignal,
			cachePath,
		});

		await assert.rejects(
			fetchToolSpecs(URL, {
				fetchImpl: offline,
				sleep: noSleep,
				timeoutSignal: liveSignal,
				cachePath,
			}),
			/fetch failed/,
		);

		const staleReasons: Error[] = [];
		const cached = await fetchToolSpecs(URL, {
			fetchImpl: offline,
			sleep: noSleep,
			timeoutSignal: liveSignal,
			cachePath,
			allowStale: true,
			onStale: (err) => staleReasons.push(err),
		});
		assert.deepEqual(cached, [SPEC]);
		assert.equal(staleReasons.length, 1);

		rmSync(dir, { recursive: true, force: true });
	});
});
