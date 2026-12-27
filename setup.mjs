import { randomBytes } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
const password = randomBytes(32).toString("hex");
writeFileSync(
  ".env",
  readFileSync(".env.example", "utf8").replaceAll("CHANGE_ME", password),
  { flag: "wx", mode: 0o600 },
);
