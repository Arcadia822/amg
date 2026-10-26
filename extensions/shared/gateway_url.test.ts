import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { normalizeGatewayUrl } from "./hints.js";

describe("AMG gateway URL normalization", () => {
	it("assumes http for a host:port copied from the serve log", () => {
		assert.equal(normalizeGatewayUrl("100.90.73.69:58088"), "http://100.90.73.69:58088");
	});

	it("keeps an explicit scheme and strips trailing slashes", () => {
		assert.equal(normalizeGatewayUrl("http://100.90.73.69:58088/"), "http://100.90.73.69:58088");
		assert.equal(normalizeGatewayUrl("https://hub.example/"), "https://hub.example");
	});

	it("keeps a reverse-proxy path prefix without a trailing slash", () => {
		assert.equal(normalizeGatewayUrl("http://hub.example:17890/amg/"), "http://hub.example:17890/amg");
	});

	it("trims surrounding whitespace", () => {
		assert.equal(normalizeGatewayUrl("  http://hub.example:17890  "), "http://hub.example:17890");
	});

	it("rejects values that are not a usable gateway base URL", () => {
		assert.equal(normalizeGatewayUrl(""), null);
		assert.equal(normalizeGatewayUrl("   "), null);
		assert.equal(normalizeGatewayUrl("ftp://hub.example"), null);
		assert.equal(normalizeGatewayUrl("http://"), null);
		assert.equal(normalizeGatewayUrl("http://hub.example:17890/?session=x"), null);
		assert.equal(normalizeGatewayUrl("http://user:pass@hub.example:17890"), null);
	});
});
