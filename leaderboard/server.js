import { createServer } from 'node:http';
import { createHash } from 'node:crypto';
import Redis from 'ioredis';

const origin = 'https://tanclin.github.io';
if (!process.env.REDIS_URL) throw Error('Missing REDIS_URL');
const db = new Redis(process.env.REDIS_URL, {
  enableOfflineQueue: false, maxRetriesPerRequest: 1, commandTimeout: 4000,
});
db.on('error', () => console.error('Leaderboard storage unavailable'));

// One atomic transaction, even if a rollout briefly runs two API instances.
// A sorted set holds best scores. Use the spelling from the winning round.
db.defineCommand('ranking', {numberOfKeys: 2, lua: `
  local scores, names = KEYS[1], KEYS[2]
  local id, name, score = ARGV[1], ARGV[2], tonumber(ARGV[3])
  local rank, best, improved = 0, 0, 0
  if id ~= '' then
    local old = redis.call('ZSCORE', scores, id)
    if not old or score > tonumber(old) then
      redis.call('ZADD', scores, score, id)
      redis.call('HSET', names, id, name)
      improved = 1
      if redis.call('ZCARD', scores) > 5000 then
        local last = redis.call('ZPOPMIN', scores)
        redis.call('HDEL', names, last[1])
      end
    end
    best = redis.call('ZSCORE', scores, id)
    if best then
      rank = 1 + redis.call('ZCOUNT', scores, '('..best, '+inf')
    else
      best, improved = 0, 0
    end
    if ARGV[4] == 'test' then
      redis.call('EXPIRE', scores, 900)
      redis.call('EXPIRE', names, 900)
    end
  end
  local top = redis.call('ZREVRANGE', scores, 0, 19, 'WITHSCORES')
  for i=1,#top,2 do top[i] = redis.call('HGET', names, top[i]) end
  return {top,rank,best,improved}
`});

function submission(data) {
  const {name, drawing, tricks, front, back, butter} = data || {};
  if (typeof name !== 'string') return;
  const nick = name.normalize('NFC').trim().replace(/ +/g, ' ');
  if (!/^[\p{L}\p{N}][\p{L}\p{N} ._-]{0,15}$/u.test(nick)) return;
  const valid = (n, max, step = 1) => Number.isInteger(n) && n >= 0 && n <= max && n % step === 0;
  const toast = n => n === 0 || n === 1000 || (valid(n, 800, 10) && n >= 100);
  // At most seven double flips count. A failed butter run forfeits its stunts.
  const {loops=0,hot=0,landings=0,pops=0}=data;
  if (!valid(loops,1200,25) || !valid(hot,1200,100) || hot>tricks ||
      !valid(landings,600,150) || !valid(pops,600,300) ||
      !valid(drawing, 1000, 10) || !valid(tricks, 1400, 100) ||
      !toast(front) || !toast(back) || !valid(butter, 500) || (butter && !front && !back)) return;
  // Older clients omit panCs. The API computes the bonus, never trust a submitted total.
  const cs = data.panCs ?? null;
  if (cs !== null && (!valid(cs, 3200) || cs < 1 || ((front || back) && butter !== 500))) return;
  const speed = cs === null ? 0 : Math.round(1000000 / (1000 + cs));
  return {nick, score: drawing + tricks + front + back + butter + speed + loops + hot + landings + pops};
}

// Public score names do not authorize a save. Only a client holding the private
// random code can address its own record. No code or profile goes into a URL.
function profileRequest(data) {
  const {name,code,action,id,state,base}=data||{};
  if(typeof name!=='string' || typeof code!=='string' || typeof id!=='string') return;
  const nick=name.normalize('NFC').trim().replace(/ +/g,' ');
  if(!/^[\p{L}\p{N}][\p{L}\p{N} ._-]{0,15}$/u.test(nick) ||
     !/^[A-HJ-NP-Z2-9]{20}$/.test(code) || !/^[a-f0-9]{32}$/.test(id) ||
     !['create','join','sync'].includes(action)) return;
  function clean(s) {
    const valid=(n,max)=>Number.isInteger(n) && n>=0 && n<=max;
    if(!s || !valid(s.xp,1e9) || !valid(s.coins,1e9) || !valid(s.record,12000) ||
       !Array.isArray(s.best) || ![4,16].includes(s.best.length) || !s.best.every(n=>valid(n,100)) ||
       ![s.cloth,s.pan,s.bread].every(n=>valid(n,2)) || typeof s.hard!=='boolean') return;
    const {xp,coins,record,best,cloth,pan,bread,hard}=s;
    return {xp,coins,record,best,cloth,pan,bread,hard};
  }
  const current=clean(state), previous=clean(base);
  if(!current || (action==='sync' && (!previous || previous.xp>current.xp))) return;
  const key=createHash('sha256').update(nick.toLowerCase()+'\0'+code).digest('hex');
  return {key,action,id,current,previous};
}

// Compare-and-set keeps simultaneous updates from two devices independent.
// The retry history prevents adding a round twice after a lost response.
const putProfile = `
  if (redis.call('GET',KEYS[1]) or '') ~= ARGV[1] then return 0 end
  if ARGV[3]=='test' then redis.call('SET',KEYS[1],ARGV[2],'EX',900)
  else redis.call('SET',KEYS[1],ARGV[2]) end
  return 1
`;
async function updateProfile(prefix,entry,send) {
  const {action,id,current,previous}=entry;
  const key=prefix+':profile:'+entry.key;
  for(let i=0;i<6;i++) {
    const raw=await db.get(key);
    if(!raw && action==='join') return send(404,{});
    const {state:cloud,recent}=raw ? JSON.parse(raw) : {state:null,recent:[]};
    // Keep old tabs working without dropping scores for the newer drawings.
    const reply=state=>send(200,{state:{...state,best:Array.from({length:current.best.length},(_,i)=>state.best[i]??0)}});
    if(recent.includes(id)) return reply(cloud);
    if(cloud && action==='create') return send(409,{});
    const next={...(cloud||current)};
    if(cloud) {
      next.record=Math.max(current.record,cloud.record);
      next.best=Array.from({length:Math.max(cloud.best.length,current.best.length)},
        (_,i)=>Math.max(cloud.best[i]??0,current.best[i]??0));
      if(action==='join') {
        // Import a guest's unlocks once. Re-linking is not an XP multiplier.
        next.xp=Math.max(cloud.xp,current.xp);
        next.coins=Math.max(cloud.coins,current.coins);
      } else {
        for(const k of ['xp','coins'])
          next[k]=Math.max(0,Math.min(1e9,cloud[k]+current[k]-previous[k]));
        for(const k of ['cloth','pan','bread','hard'])
          if(previous[k]!==current[k]) next[k]=current[k];
      }
    }
    const value=JSON.stringify({state:next,recent:[id,...recent.slice(0,31)]});
    if(raw && JSON.stringify(next)===JSON.stringify(cloud) &&
       action==='sync' && JSON.stringify(current)===JSON.stringify(previous)) return reply(cloud);
    if(await db.eval(putProfile,1,key,raw||'',value,prefix)) return reply(next);
  }
  send(503,{});
}

// Short-lived, per-client write limits. No addresses stored with results.
const counts = new Map();
setInterval(() => counts.clear(), 60000).unref();
const server = createServer(async (req, res) => {
  function send(status, body) {
    res.writeHead(status, {'Content-Type':'application/json; charset=utf-8', 'Cache-Control':'no-store'});
    res.end(JSON.stringify(body));
  }
  if (req.url === '/healthz') return send(db.status === 'ready' ? 200 : 503, {ready:db.status === 'ready'});
  const test = ['/test-scores','/test-stats','/test-profile'].includes(req.url) && Date.now() < Number(process.env.TEST_UNTIL);
  if (!test && !['/scores','/stats','/profile'].includes(req.url)) return send(404, {});
  const stats = req.url.endsWith('stats');
  const profile = req.url.endsWith('profile');
  res.setHeader('Access-Control-Allow-Origin', origin);
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Max-Age', '600');
  if (req.method === 'OPTIONS') return send(204);
  if (profile && req.method!=='POST') return send(405,{});
  let entry;
  if (req.method === 'POST') {
    if (req.headers.origin !== origin) return send(403, {});
    if (req.headers['content-type']?.split(';')[0] !== 'application/json') return send(415, {});
    const ip = req.headers['cf-connecting-ip'] || req.headers['x-forwarded-for']?.split(',').at(-1).trim() || req.socket.remoteAddress;
    const count = counts.get(ip) || 0;
    if (count >= 30 || counts.size > 20000) return send(429, {});
    counts.set(ip, count + 1);
    try {
      const buf = [];
      let size = 0;
      for await (const chunk of req) {
        size += chunk.length;
        if (size > 1024) return send(413, {});
        buf.push(chunk);
      }
      const data = JSON.parse(Buffer.concat(buf).toString());
      if (profile) entry=profileRequest(data);
      else if (stats) {
        if (['burnt','medium','perfect'].includes(data?.outcome)) entry = data.outcome;
      } else entry = submission(data);
    } catch { return send(400, {}); }
    if (!entry) return send(400, {});
  } else if (req.method !== 'GET') return send(405, {});
  try {
    const prefix = test ? 'test' : 'kruh';
    if (profile) return await updateProfile(prefix,entry,send);
    if (stats) {
      // Anonymous counters are independent of opt-in nickname submissions.
      const key = prefix + ':stats';
      const tx = db.multi();
      if (entry) tx.hincrby(key, entry, 1);
      if (test && entry) tx.expire(key, 900);
      const result = await tx.hmget(key, 'burnt', 'medium', 'perfect').exec();
      if (result.some(([error]) => error)) throw Error('stats');
      const [burnt, medium, perfect] = result.at(-1)[1].map(Number);
      return send(200, {burnt, medium, perfect});
    }
    const name = entry?.nick ?? '';
    const [rows, rank, best, improved] = await db.ranking(prefix+':scores', prefix+':names',
      name.toLowerCase(), name, entry?.score ?? 0, prefix);
    const top = [];
    let place = 0;
    for (let i=0; i<rows.length; i+=2) {
      if (!i || rows[i+1] !== rows[i-1]) place = top.length + 1;
      top.push({name:rows[i], score:Number(rows[i+1]), rank:place});
    }
    send(200, entry ? {top, rank, best:Number(best), improved:!!improved} : {top});
  } catch { send(503, {}); }
});
server.requestTimeout = 15000;
server.listen(process.env.PORT || 10000, '0.0.0.0');
process.on('SIGTERM', () => server.close(() => db.disconnect()));
