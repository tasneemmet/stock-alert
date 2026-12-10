require('dotenv').config({ path: '../api/.env' });
const { createClient } = require('redis');
const { Pool } = require('pg');

const REDIS_URL = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
const DATABASE_URL =
  process.env.DB_URL ||
  process.env.DATABASE_URL ||
  'postgres://alerts_user:alerts_pass@127.0.0.1:5432/alerts_db';

const STREAM = process.env.TRIGGERS_STREAM || 'triggers';
const GROUP = process.env.TRIGGERS_GROUP || 'notifier_group';
const CONSUMER = process.env.TRIGGERS_CONSUMER || 'notifier_1';

const redis = createClient({
  url: REDIS_URL,
  socket: {
    reconnectStrategy: (retries) => Math.min(retries * 200, 3000),
  },
});

redis.on('error', (err) => {
  console.warn('[REDIS WARN] Connection/socket error:', err.message);
});

redis.on('reconnecting', () => {
  console.log('[REDIS] Reconnecting to Redis...');
});

redis.on('ready', () => {
  console.log('[REDIS] Connected and ready.');
});

const pool = new Pool({ connectionString: DATABASE_URL });

async function ensureGroup() {
  while (true) {
    try {
      await redis.xGroupCreate(STREAM, GROUP, '0', { MKSTREAM: true });
      console.log(`Created consumer group "${GROUP}" on stream "${STREAM}"`);
      return;
    } catch (err) {
      if (String(err.message).includes('BUSYGROUP')) {
        return;
      }
      console.warn('[REDIS WARN] Waiting for stream/group setup:', err.message);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

async function processTrigger(fields) {
  const alertId = fields.alert_id;
  const symbol = fields.symbol;
  const price = fields.price ?? fields.current_price;
  const targetPrice = fields.target_price;
  const direction = fields.direction;
  const rawTs = fields.ts ?? fields.triggered_at;
  const priceTs = rawTs ? Number(rawTs) : null;

  if (!alertId) {
    throw new Error('Missing alert_id in trigger message');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const updateRes = await client.query(
      `UPDATE alerts
       SET status = 'triggered', triggered_at = NOW()
       WHERE id = $1 AND status = 'active'
       RETURNING id, user_id, symbol, target_price, direction`,
      [alertId]
    );

    if (updateRes.rowCount === 1) {
      const alertRow = updateRes.rows[0];
      const userId = fields.user_id ?? alertRow.user_id;
      const payload = JSON.stringify({
        alert_id: alertId,
        user_id: userId,
        symbol: symbol ?? alertRow.symbol,
        price,
        target_price: targetPrice ?? alertRow.target_price,
        direction: direction ?? alertRow.direction,
        ts: priceTs,
      });

      await client.query(
        `INSERT INTO notifications (alert_id, user_id, payload, status, price_ts)
         VALUES ($1, $2, $3::jsonb, 'pending', $4)
         ON CONFLICT (alert_id) DO NOTHING`,
        [alertId, userId, payload, priceTs]
      );
    }

    await client.query('COMMIT');
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

async function sendPendingNotifications() {
  const client = await pool.connect();
  try {
    const res = await client.query(
      `SELECT id, alert_id, user_id, payload, price_ts
       FROM notifications
       WHERE status = 'pending'
       ORDER BY id ASC
       LIMIT 50`
    );

    for (const row of res.rows) {
      console.log(`[NOTIFY] user=${row.user_id} alert=${row.alert_id} payload=${JSON.stringify(row.payload)}`);

      const sentAtMs = Date.now();
      const upd = await client.query(
        `UPDATE notifications
         SET status = 'sent', sent_at = NOW()
         WHERE id = $1 AND status = 'pending'
         RETURNING sent_at`,
        [row.id]
      );

      if (upd.rowCount === 1 && row.price_ts) {
        const latencyMs = sentAtMs - Number(row.price_ts);
        console.log(`[LATENCY] notification_id=${row.id} alert_id=${row.alert_id} latency=${latencyMs}ms`);
      }
    }
  } finally {
    client.release();
  }
}

async function handleMessage(msg) {
  if (!msg) return;
  if (!msg.message.alert_id) {
    console.error(`Dropping invalid trigger ${msg.id} (no alert_id)`);
    await redis.xAck(STREAM, GROUP, msg.id);
    return;
  }
  try {
    await processTrigger(msg.message);
    await redis.xAck(STREAM, GROUP, msg.id);
  } catch (err) {
    // no ACK: the message stays pending and reclaimPending() retries it
    console.error(`Trigger ${msg.id} failed, will retry:`, err.message);
  }
}

// Re-process triggers that were delivered but never ACKed (crash/DB error).
async function reclaimPending() {
  let cursor = '0-0';
  do {
    const res = await redis.xAutoClaim(STREAM, GROUP, CONSUMER, 30000, cursor, { COUNT: 20 });
    cursor = res.nextId;
    for (const msg of res.messages) await handleMessage(msg);
  } while (cursor !== '0-0');
}

async function consumeLoop() {
  await ensureGroup();
  console.log(`Notifier started. Listening on stream "${STREAM}"...`);
  let lastReclaim = 0;

  while (true) {
    try {
      if (!redis.isOpen) {
        await new Promise((r) => setTimeout(r, 1000));
        continue;
      }

      if (Date.now() - lastReclaim > 10000) {
        await reclaimPending();
        lastReclaim = Date.now();
      }

      const response = await redis.xReadGroup(
        GROUP,
        CONSUMER,
        [{ key: STREAM, id: '>' }],
        { COUNT: 20, BLOCK: 1000 }
      );

      if (response && response.length > 0) {
        for (const streamItem of response) {
          for (const msg of streamItem.messages) {
            await handleMessage(msg);
          }
        }
      }

      await sendPendingNotifications();
    } catch (err) {
      console.error('Error in notifier loop:', err.message || err);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

async function start() {
  await redis.connect();
  await consumeLoop();
}

start().catch((err) => {
  console.error('Fatal error:', err);
  process.exit(1);
});