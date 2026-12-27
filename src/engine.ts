import { redis, env } from "./db.js";
import { randomUUID, createHash } from "node:crypto";
import { z } from "zod";
export const name = z.string().regex(/^[a-zA-Z0-9_-]{1,64}$/);
export const input = z
  .strictObject({
    type: name,
    payload: z.record(z.string(), z.unknown()).default({}),
    priority: z.int().min(0).max(9).default(0),
    attempts: z.int().min(1).max(12).default(3),
    timeoutMs: z.int().min(10).max(3600000).default(30000),
    delayMs: z.int().min(0).max(31536000000).optional(),
    runAt: z.iso.datetime().optional(),
    everyMs: z.int().min(1000).max(31536000000).optional(),
  })
  .refine((x) => x.delayMs === undefined || !x.runAt);
export type RecordJob = Omit<z.output<typeof input>, "payload"> & {
  payload: string;
  id: string;
  queue: string;
  state: string;
  attempt: number;
  version: number;
  token?: string;
  member?: string;
  result?: string;
};
export function expose({ token, member, payload, result, ...job }: RecordJob) {
  return {
    ...job,
    payload: JSON.parse(payload) as unknown,
    result: result ? (JSON.parse(result) as unknown) : undefined,
  };
}
export async function get(id: string) {
  const s = await redis.get("ns:j:" + id);
  return s ? (JSON.parse(s) as RecordJob) : null;
}
export async function submit(
  queue: string,
  data: z.output<typeof input>,
  key?: string,
) {
  const { delayMs, runAt, payload, ...opts } = data;
  const j = {
    ...opts,
    queue,
    id: randomUUID(),
    payload: JSON.stringify(payload),
    attempt: 0,
    version: 0,
  };
  return change(
    "add",
    j.id,
    queue,
    JSON.stringify(j),
    key || "",
    String(runAt ? Date.parse(runAt) : 0),
    String(delayMs || 0),
    createHash("sha256").update(JSON.stringify(data)).digest("hex"),
  );
}
export async function change(
  action: string,
  id = "",
  queue = "",
  ...args: string[]
) {
  const s = await redis.eval(script, {
    arguments: [
      action,
      id,
      "ns:q:" + queue + ":",
      String(env.LEASE_MS),
      ...args,
    ],
  });
  return typeof s === "string" ? (JSON.parse(s) as RecordJob) : null;
}
// A single Redis instance serializes these bounded transitions. Payloads stay opaque.
const script = `
local r=redis.call
local op,id,q,ttl=unpack(ARGV)
local t=r('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local function read(i)
 local raw=r('GET','ns:j:'..i)
 if raw then return cjson.decode(raw) end
end
local function save(j,state,reason)
 j.state=state
 j.version=j.version+1
 j.updatedAt=now
 local raw=cjson.encode(j)
 r('SET','ns:j:'..j.id,raw)
 r('XADD','ns:events','*','job',raw,'reason',reason or '')
 r('HINCRBY','ns:metrics',state,1)
 return raw
end
local function ready(j)
 j.member=string.format('%020d',r('INCR','ns:sequence'))..':'..j.id
 r('ZADD',q..'ready',-j.priority,j.member)
 return save(j,'pending')
end
local function fail(j,reason)
 r('ZREM',q..'leases',j.id)
 j.token=nil
 save(j,'failed',reason)
 if j.attempt>=j.attempts then
  r('ZADD',q..'dead',now,j.id)
  return save(j,'dead-lettered',reason)
 end
 j.due=now+1000*2^(j.attempt-1)
 r('ZADD',q..'due',j.due,j.id)
 return save(j,'retrying',reason)
end
if op=='add' then
 local k=q..'idem:'..ARGV[6]
 if ARGV[6]~='' then
  local old=r('GET',k)
  if old then
   if string.sub(old,37)~=ARGV[9] then return nil end
   return r('GET','ns:j:'..string.sub(old,1,36))
  end
  r('SET',k,id..ARGV[9],'EX',86400)
 end
 local j=cjson.decode(ARGV[5])
 j.createdAt=now
 j.due=math.max(tonumber(ARGV[7]),now+tonumber(ARGV[8]))
 r('ZADD',q..'all',now,id)
 if j.due>now or j.everyMs then
  r('ZADD',q..'due',j.due,id)
  return save(j,'delayed')
 end
 return ready(j)
end
if op=='tick' then
 for _,i in ipairs(r('ZRANGEBYSCORE',q..'leases','-inf',now,'LIMIT',0,32)) do
  fail(read(i),'lease expired')
 end
 for n,i in ipairs(r('ZRANGEBYSCORE',q..'due','-inf',now,'LIMIT',0,#ARGV-4)) do
  local j=read(i)
  r('ZREM',q..'due',i)
  if j.everyMs then
   j.due=j.due+(math.floor((now-j.due)/j.everyMs)+1)*j.everyMs
   r('ZADD',q..'due',j.due,i)
   save(j,'delayed','occurrence')
   j.parent=i
   j.id=ARGV[4+n]
   j.createdAt=now
   j.due=now
   j.everyMs=nil
   j.version=0
   r('ZADD',q..'all',now,j.id)
  end
  ready(j)
 end
 return nil
end
if op=='claim' then
 local m=r('ZPOPMIN',q..'ready')[1]
 if not m then return nil end
 local j=read(string.sub(m,22))
 j.member=nil
 j.attempt=j.attempt+1
 j.token=ARGV[5]
 j.worker=ARGV[6]
 r('ZADD',q..'leases',now+ttl,j.id)
 return save(j,'processing')
end
local j=read(id)
if not j or q~='ns:q:'..j.queue..':' then return nil end
if op=='cancel' then
 if j.state=='pending' then r('ZREM',q..'ready',j.member)
 elseif j.state=='processing' then r('ZREM',q..'leases',id)
 elseif j.state=='delayed' or j.state=='retrying' then r('ZREM',q..'due',id)
 else return nil end
 j.token=nil
 return save(j,'cancelled')
end
if op=='replay' and j.state=='dead-lettered' then
 r('ZREM',q..'dead',id)
 j.attempt=0
 return ready(j)
end
if j.state~='processing' or j.token~=ARGV[5] or tonumber(r('ZSCORE',q..'leases',id))<=now then return nil end
if op=='beat' then
 r('ZADD',q..'leases',now+ttl,id)
 return cjson.encode(j)
elseif op=='fail' then return fail(j,ARGV[6])
elseif op=='done' then
 r('ZREM',q..'leases',id)
 j.token=nil
 j.result=ARGV[6]
 return save(j,'completed')
end
`;
export const tick = (queue: string) =>
  change("tick", "", queue, ...Array.from({ length: 16 }, () => randomUUID()));
