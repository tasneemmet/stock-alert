// End-to-end smoke test: alert -> price crosses target -> exactly ONE notification.
// Run from /notifier while postgres, redis, matching-engine.js and notifier/index.js are running.
//   node smoke-test.js
require('dotenv').config({ path: '../api/.env' });
const { createClient } = require('redis');
const { Pool } = require('pg');

const REDIS_URL = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
const DATABASE_URL = process.env.DB_URL || process.env.DATABASE_URL ||
  'postgres://alerts_user:alerts_pass@127.0.0.1:5432/alerts_db';
const SYMBOL = 'SMOKETEST';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

(async () => {
  const redis = createClient({ url: REDIS_URL });
  const pool = new Pool({ connectionString: DATABASE_URL });
  await redis.connect();

  // 1) alert in Postgres (same columns as the Laravel migration)
  const { rows } = await pool.query(
    `INSERT INTO alerts (user_id, symbol, target_price, direction)
     VALUES (1, $1, 200, 'above') RETURNING id`, [SYMBOL]);
  const id = String(rows[0].id);

  // 2) alert in Redis exactly like AlertCache::put (hash first, then zset)
  await redis.hSet(`alert:${id}`, 'user_id', '1');
  await redis.zAdd(`alerts:${SYMBOL}:above`, { score: 200, value: id });

  // 3) price crosses the target, then a second price (must NOT create a 2nd notification)
  await redis.xAdd('prices', '*', { symbol: SYMBOL, price: '210', ts: String(Date.now()) });

  let notif = null;
  for (let i = 0; i < 20 && !notif; i++) {
    await sleep(500);
    const r = await pool.query(`SELECT * FROM notifications WHERE alert_id = $1`, [id]);
    if (r.rows[0] && r.rows[0].status === 'sent') notif = r.rows[0];
  }

  await redis.xAdd('prices', '*', { symbol: SYMBOL, price: '220', ts: String(Date.now()) });
  await sleep(2000);

  const count = (await pool.query(`SELECT count(*)::int AS c FROM notifications WHERE alert_id = $1`, [id])).rows[0].c;
  const status = (await pool.query(`SELECT status FROM alerts WHERE id = $1`, [id])).rows[0].status;

  const checks = {
    'notification created and sent': !!notif,
    'exactly one notification': count === 1,
    'alert status is triggered': status === 'triggered',
    'notification has the right user_id': notif && String(notif.user_id) === '1',
  };
  for (const [k, v] of Object.entries(checks)) console.log(v ? 'PASS' : 'FAIL', '-', k);

  // cleanup
  await pool.query(`DELETE FROM alerts WHERE id = $1`, [id]);
  await redis.del(`alert:${id}`);
  await redis.quit(); await pool.end();
  process.exit(Object.values(checks).every(Boolean) ? 0 : 1);
})().catch((e) => { console.error(e); process.exit(1); });
