import { db } from "./db.js";
import { randomBytes, createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
try {
  switch (process.argv[2]) {
    case "migrate":
      await db.query(await readFile("src/migrations/001.sql", "utf8"));
      break;
    case "key": {
      const key = randomBytes(32).toString("hex");
      await db.query("INSERT INTO api_keys(digest) VALUES ($1)", [
        createHash("sha256").update(key).digest("hex"),
      ]);
      console.log(key);
      break;
    }
    case "revoke":
      await db.query("DELETE FROM api_keys WHERE digest=$1", [process.argv[3]]);
      break;
    default:
      throw Error("Use migrate, key or revoke <digest>");
  }
} finally {
  await db.end();
}
