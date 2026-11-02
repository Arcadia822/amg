import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { SseParser } from "./sse.js";

describe("AMG SSE parser", () => {
	it("parses an event frame in one chunk", () => {
		const parser = new SseParser();
		const frames = parser.push('event: notification\ndata: {"event_id":"evt_1"}\n\n');
		assert.deepEqual(frames, [{ event: "notification", data: '{"event_id":"evt_1"}' }]);
	});

	it("returns nothing until the blank line that closes the frame", () => {
		const parser = new SseParser();
		assert.deepEqual(parser.push("event: ready\n"), []);
		assert.deepEqual(parser.push("data: {}\n"), []);
		assert.deepEqual(parser.push("\n"), [{ event: "ready", data: "{}" }]);
	});

	it("reassembles a frame split across arbitrary chunk boundaries", () => {
		const parser = new SseParser();
		const wire = 'event: notification\ndata: {"event_id":"evt_2"}\n\n';
		const frames: Array<{ event: string; data: string }> = [];
		for (const piece of [wire.slice(0, 7), wire.slice(7, 20), wire.slice(20, 33), wire.slice(33)]) {
			frames.push(...parser.push(piece));
		}
		assert.deepEqual(frames, [{ event: "notification", data: '{"event_id":"evt_2"}' }]);
	});

	it("accepts CRLF and a lone CR as line terminators", () => {
		const parser = new SseParser();
		assert.deepEqual(parser.push("event: ready\r\n\r\n"), [{ event: "ready", data: "" }]);
		assert.deepEqual(parser.push("event: notification\rdata: {}\r\r\n"), [
			{ event: "notification", data: "{}" },
		]);
	});

	it("waits for the LF when a chunk ends on CR", () => {
		const parser = new SseParser();
		assert.deepEqual(parser.push("event: ready\r"), []);
		assert.deepEqual(parser.push("\n\r"), []);
		assert.deepEqual(parser.push("\n"), [{ event: "ready", data: "" }]);
	});

	it("joins multiple data lines with a newline", () => {
		const parser = new SseParser();
		const frames = parser.push("event: notification\ndata: line one\ndata: line two\n\n");
		assert.deepEqual(frames, [{ event: "notification", data: "line one\nline two" }]);
	});

	it("ignores comments and keepalives", () => {
		const parser = new SseParser();
		assert.deepEqual(parser.push(": keepalive\n\n"), []);
		assert.deepEqual(
			parser.push(": keepalive\nevent: ready\ndata: {}\n\n"),
			[{ event: "ready", data: "{}" }],
		);
	});

	it("ignores unknown fields and id/retry lines", () => {
		const parser = new SseParser();
		const frames = parser.push("id: 7\nretry: 5000\nunknown: x\nevent: notification\ndata: {}\n\n");
		assert.deepEqual(frames, [{ event: "notification", data: "{}" }]);
	});

	it("parses several frames out of one chunk in order", () => {
		const parser = new SseParser();
		const frames = parser.push("event: ready\ndata: {}\n\nevent: notification\ndata: a\n\nevent: notification\ndata: b\n\n");
		assert.deepEqual(frames, [
			{ event: "ready", data: "{}" },
			{ event: "notification", data: "a" },
			{ event: "notification", data: "b" },
		]);
	});

	it("drops a truncated trailing frame and can be reset", () => {
		const parser = new SseParser();
		assert.deepEqual(parser.push('event: notification\ndata: {"event_id":"evt_3"}'), []);
		parser.reset();
		assert.deepEqual(parser.push('\ndata: {"event_id":"evt_4"}\n\n'), [{ event: "", data: '{"event_id":"evt_4"}' }]);
	});
});
