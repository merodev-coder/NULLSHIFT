import { transitions } from "./policy.js";
// A single Redis instance serializes these bounded transitions. Payloads stay opaque.
export const script = `
local r=redis.call
local op,id,q,ttl=unpack(ARGV)
local limit=tonumber(table.remove(ARGV,5))
local p=cjson.decode(r('GET',q..'policy') or '{}')
local allowed=cjson.decode('${JSON.stringify(transitions)}')
local function full()
 return r('ZCARD',q..'ready')+r('ZCARD',q..'due')+r('ZCARD',q..'leases')>=(p.maxPending or 10000)
end
local function overloaded()
 return r('XLEN','ns:events')>=limit or r('EXISTS','ns:pressure')==1
end
local t=r('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
local function read(i)
 local raw=r('GET','ns:j:'..i)
 if raw then
 local j=cjson.decode(raw)
 assert(j.id==i and q=='ns:q:'..j.queue..':' and allowed[j.state] and type(j.attempt)=='number' and type(j.version)=='number','invalid record')
 return j
end
end
local function observe(label,ms)
 local bucket='inf'
 for _,cut in ipairs({5,10,25,50,100,500,1000,5000}) do if ms<=cut then bucket=tostring(cut) break end end
 r('HINCRBY','ns:timing',label..'_bin_'..bucket,1)
end
local function save(j,state,reason)
 if j.state then
 local ok=false
 for _,v in ipairs(allowed[j.state]) do if v==state then ok=true end end
 assert(ok,'illegal transition')
 end
 if state=='completed' or state=='cancelled' or state=='dead-lettered' then
 r('ZADD','ns:archive',math.max(now+1000*(p[state] or 86400),j.keepUntil or 0),j.id)
 if j.dependsOn then r('SREM','ns:refs:'..j.dependsOn,j.id) end
 end
 if j.state=='processing' and j.startedAt then
 j.duration=now-j.startedAt
 observe('execution',j.duration)
 r('HINCRBY','ns:timing','executionMs',j.duration)
 end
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
 local raw=save(j,'pending')
 r('PUBLISH',q..'wake','1')
 return raw
end
local function fail(j,reason)
 r('ZREM',q..'leases',j.id)
 j.token=nil
 j.failure={category=reason,attempt=j.attempt,at=now}
 if reason=='lease expired' then r('HINCRBY','ns:timing','expired',1) end
 save(j,'failed',reason)
 if reason=='permanent' or j.attempt>=j.attempts then
  r('ZADD',q..'dead',now,j.id)
  return save(j,'dead-lettered',reason)
 end
 local delay=(p.baseMs or 1000)*(p.backoff=='fixed' and 1 or 2^(j.attempt-1))
 j.due=now+math.floor(math.min(delay,p.capMs or 3600000)*(1-(p.jitter or 0)*math.random()))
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

 end
 local j=cjson.decode(ARGV[5])
 p=cjson.decode(ARGV[10])
 if full() then return 'capacity' end
 if overloaded() then return 'overload' end
 if j.dependsOn then
 local parent=r('GET','ns:j:'..j.dependsOn)
 if not parent or cjson.decode(parent).queue~=j.queue or cjson.decode(parent).everyMs or j.everyMs then return 'dependency' end
 r('SADD','ns:refs:'..j.dependsOn,id)
 end
 if ARGV[6]~='' then
 r('SET',k,id..ARGV[9],'EX',p.idempotency)
 j.keepUntil=now+p.idempotency*1000
 end
 r('HINCRBY','ns:metrics','submitted',1)
 j.createdAt=now
 j.due=math.max(tonumber(ARGV[7]),now+tonumber(ARGV[8]))
 r('ZADD',q..'all',now,id)
 if j.due>now or j.everyMs or j.dependsOn then
  r('ZADD',q..'due',j.due,id)
  return save(j,'delayed')
 end
 return ready(j)
end
if op=='tick' then
 if not p.maxConcurrent then return nil end
 for _,i in ipairs(r('ZRANGEBYSCORE',q..'leases','-inf',now,'LIMIT',0,32)) do
  local j=read(i)
 if j and j.state=='processing' then fail(j,'lease expired') end
 end
 for n,i in ipairs(r('ZRANGEBYSCORE',q..'due','-inf',now,'LIMIT',0,#ARGV-4)) do
  local j=read(i)
  if j and (j.state=='delayed' or j.state=='retrying') then
  local dep=j.dependsOn and read(j.dependsOn)
  local failed=dep and (dep.state=='dead-lettered' or dep.state=='cancelled')
  if j.dependsOn and (not dep or (dep.state~='completed' and not failed)) then
   r('ZADD',q..'due',now+500,i)
  elseif failed and j.onFailure=='cancel' then
   r('ZREM',q..'due',i)
   save(j,'cancelled','dependency')
  elseif j.everyMs and (full() or overloaded()) then
   r('ZADD',q..'due',now+1000,i)
  else
  r('ZREM',q..'due',i)
  j.dependsOn=nil
  if dep then r('SREM','ns:refs:'..dep.id,i) end
  local skip=false
  if j.everyMs then
   skip=j.missed=='skip' and now-j.due>=j.everyMs
   j.due=j.due+(math.floor((now-j.due)/j.everyMs)+1)*j.everyMs
   r('ZADD',q..'due',j.due,i)
   save(j,'delayed','occurrence')
   if not skip then
   j.parent=i
   j.id=ARGV[4+n]
   j.createdAt=now
   j.due=now
   j.everyMs=nil
   j.version=0
   j.state=nil
   j.keepUntil=nil
   r('ZADD',q..'all',now,j.id)
  end
  end
  if not skip then ready(j) end
  end
  end
 end
 return nil
end
if op=='claim' then
 if not p.maxConcurrent and ARGV[7]=='registered' then return nil end
 if p.executionPaused or r('ZCARD',q..'leases')>=(p.maxConcurrent or 128) then return nil end
 local m=r('ZRANGE',q..'ready',0,0)[1]
 if m and (p.fairEvery or 0)>0 and r('INCR',q..'turn')%p.fairEvery==0 then
 for priority=0,9 do
 local first=r('ZRANGEBYSCORE',q..'ready',-priority,-priority,'LIMIT',0,1)[1]
 if first and first<m then m=first end
 end
 end
 if not m then return nil end
 local j=read(string.sub(m,22))
 if not j or j.state~='pending' or j.member~=m then return redis.error_reply('inconsistent ready index') end
 r('ZREM',q..'ready',m)
 j.startedAt=now
 j.waitMs=now-j.updatedAt
 observe('wait',j.waitMs)
 r('HINCRBY','ns:timing','waitMs',j.waitMs)
 j.member=nil
 j.attempt=j.attempt+1
 j.token=ARGV[5]
 j.worker=ARGV[6]
 r('ZADD',q..'leases',now+ttl,j.id)
 return save(j,'processing')
end
local j=read(id)
if not j or q~='ns:q:'..j.queue..':' then return nil end
if op=='archive' and j.version==tonumber(ARGV[5]) and (j.state=='completed' or j.state=='cancelled' or j.state=='dead-lettered') and tonumber(r('ZSCORE','ns:archive',id) or 'inf')<=now then
 if r('SCARD','ns:refs:'..id)>0 then r('ZADD','ns:archive',now+60000,id) return nil end
 r('ZREM',q..'all',id)
 r('ZREM',q..'dead',id)
 r('ZREM','ns:archive',id)
 r('ZADD','ns:archiving',j.version,id)
 r('DEL','ns:j:'..id)
 return cjson.encode(j)
end
if op=='cancel' then
 if j.state=='pending' then r('ZREM',q..'ready',j.member)
 elseif j.state=='processing' then r('ZREM',q..'leases',id)
 elseif j.state=='delayed' or j.state=='retrying' then r('ZREM',q..'due',id)
 else return nil end
 j.token=nil
 return save(j,'cancelled')
end
if (op=='replay' or op=='cancel') and ARGV[5] then p=cjson.decode(ARGV[5]) end
if op=='replay' and j.state=='dead-lettered' then
 if full() then return 'capacity' end
 if overloaded() then return 'overload' end
 r('ZREM','ns:archive',id)
 r('ZREM',q..'dead',id)
 j.failure=nil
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
