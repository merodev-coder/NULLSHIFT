import { test } from "node:test";
import assert from "node:assert/strict";
import { Nullshift } from "../sdk/index.js";
test("require TLS off loopback", () =>
  assert.throws(() => new Nullshift("http://example.org", "secret")));
test("prevent path traversal", () =>
  assert.throws(() =>
    new Nullshift("http://localhost", "example").get("../metrics"),
  ));
