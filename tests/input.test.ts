import { test } from "node:test";
import assert from "node:assert/strict";
import { Nullshift } from "../sdk/index.js";
import { safe } from "../src/json.js";
test("reject invalid PostgreSQL JSON and bound nesting", () => {
  assert.equal(safe({ x: ["\ud800"] }), false);
  assert.equal(safe({ x: "\0" }), false);
  assert.equal(safe({ x: "💡" }), true);
  assert.equal(safe(JSON.parse("[".repeat(40) + "0" + "]".repeat(40))), false);
});
test("require TLS off loopback", () =>
  assert.throws(() => new Nullshift("http://example.org", "secret")));
test("prevent path traversal", () =>
  assert.throws(() =>
    new Nullshift("http://localhost", "example").get("../metrics"),
  ));
