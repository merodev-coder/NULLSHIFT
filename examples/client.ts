import { Nullshift } from "../sdk/index.js";
const client = new Nullshift(
  "http://127.0.0.1:" + (process.env.PORT || 3000),
  process.env.API_KEY!,
);
const job = await client.submit(
  "default",
  { type: "sleep", payload: { ms: 5200 } },
  crypto.randomUUID(),
);
console.log(job.id, job.state);
