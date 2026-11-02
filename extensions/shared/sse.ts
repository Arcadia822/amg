/**
 * Incremental Server-Sent Events parser for the AMG session endpoint.
 *
 * It decodes bytes already split into text chunks by the caller, so a frame may
 * arrive in any number of pieces: the event name in one chunk, the data line in
 * the next, the blank line that ends it in a third. Nothing is buffered beyond
 * one incomplete line, and a parsed frame is returned as soon as its terminating
 * blank line arrives.
 *
 * Supported fields are exactly the ones the endpoint contract uses: `event` and
 * `data`. Comments (a line starting with `:`, which is also the keepalive) never
 * produce a frame; `id` and `retry` and any unknown field are ignored because the
 * stream is not resumable and carries no retry hint of its own.
 */

export interface SseFrame {
	/** Event name, empty when the frame carried only data. */
	event: string;
	/** Data lines joined with newlines, empty when the frame carried only an event name. */
	data: string;
}

export class SseParser {
	private buffer = "";
	private eventName = "";
	private dataLines: string[] = [];

	/** Feed one decoded chunk and return every frame it completed. */
	push(chunk: string): SseFrame[] {
		this.buffer += chunk;
		const frames: SseFrame[] = [];
		for (;;) {
			const line = this.takeLine();
			if (line === null) {
				break;
			}
			const frame = this.consumeLine(line);
			if (frame !== null) {
				frames.push(frame);
			}
		}
		return frames;
	}

	/**
	 * Drop any partially parsed state. A caller that reconnects uses a new parser,
	 * so a truncated frame is never completed with bytes from another stream.
	 */
	reset(): void {
		this.buffer = "";
		this.eventName = "";
		this.dataLines = [];
	}

	/**
	 * Take one complete line off the buffer, honoring LF, CRLF and a lone CR.
	 * A trailing CR at the end of the buffer is incomplete: it may be the first
	 * half of a CRLF whose LF has not arrived yet, so the parser waits instead of
	 * splitting a frame in the wrong place.
	 */
	private takeLine(): string | null {
		for (let i = 0; i < this.buffer.length; i += 1) {
			const ch = this.buffer[i];
			if (ch === "\n") {
				const line = this.buffer.slice(0, i);
				this.buffer = this.buffer.slice(i + 1);
				return line;
			}
			if (ch === "\r") {
				if (i + 1 >= this.buffer.length) {
					return null;
				}
				const line = this.buffer.slice(0, i);
				this.buffer = this.buffer.slice(this.buffer[i + 1] === "\n" ? i + 2 : i + 1);
				return line;
			}
		}
		return null;
	}

	/** Interpret one line; a blank line closes the frame and is returned. */
	private consumeLine(line: string): SseFrame | null {
		if (line === "") {
			return this.dispatch();
		}
		if (line.startsWith(":")) {
			return null;
		}
		const colon = line.indexOf(":");
		const field = colon === -1 ? line : line.slice(0, colon);
		let value = colon === -1 ? "" : line.slice(colon + 1);
		if (value.startsWith(" ")) {
			value = value.slice(1);
		}
		if (field === "event") {
			this.eventName = value;
		} else if (field === "data") {
			this.dataLines.push(value);
		}
		return null;
	}

	/** Close the current frame. An empty block with no fields yields nothing. */
	private dispatch(): SseFrame | null {
		if (this.eventName === "" && this.dataLines.length === 0) {
			return null;
		}
		const frame: SseFrame = { event: this.eventName, data: this.dataLines.join("\n") };
		this.eventName = "";
		this.dataLines = [];
		return frame;
	}
}
