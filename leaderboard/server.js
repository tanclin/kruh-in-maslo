import { createServer } from 'node:http';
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
  // 28 seconds, at most 30 jumps, two completed flips each.
  if (!valid(drawing, 1000, 10) || !valid(tricks, 6000, 100) ||
      !toast(front) || !toast(back) || !valid(butter, 500) || (butter && !front && !back)) return;
  // Older clients omit panCs. The API computes the bonus, never trust a submitted total.
  const cs = data.panCs ?? null;
  if (cs !== null && (!valid(cs, 3200) || cs < 1 || ((front || back) && butter !== 500))) return;
  const speed = cs === null ? 0 : Math.round(1000000 / (1000 + cs));
  return {nick, score: drawing + tricks + front + back + butter + speed};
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
  const test = ['/test-scores','/test-stats'].includes(req.url) && Date.now() < Number(process.env.TEST_UNTIL);
  if (!test && !['/scores','/stats'].includes(req.url)) return send(404, {});
  const stats = req.url.endsWith('stats');
  res.setHeader('Access-Control-Allow-Origin', origin);
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  res.setHeader('Access-Control-Max-Age', '600');
  if (req.method === 'OPTIONS') return send(204);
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
      if (stats) {
        if (['burnt','medium','perfect'].includes(data?.outcome)) entry = data.outcome;
      } else entry = submission(data);
    } catch { return send(400, {}); }
    if (!entry) return send(400, {});
  } else if (req.method !== 'GET') return send(405, {});
  try {
    const prefix = test ? 'test' : 'kruh';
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