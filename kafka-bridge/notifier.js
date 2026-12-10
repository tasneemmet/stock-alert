// B2 + B4: notification service on "alerts.triggered".
// Offsets are committed only after the notification was stored. After 3 failed attempts
// the message goes to the dead letter topic "alerts.dlq" and processing continues.
const { Kafka } = require('kafkajs');
const { Pool } = require('pg');
const { BROKER, ensureTopics } = require('./topics');

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const kafka = new Kafka({ clientId: 'kafka-notifier', brokers: [BROKER] });
const consumer = kafka.consumer({ groupId: 'notifier-kafka' });
const producer = kafka.producer();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Same logic as the Redis notifier: conditional UPDATE + notification row in one transaction.
async function processTrigger(t) {
  const db = await pool.connect();
  try {
    await db.query('BEGIN');
    const upd = await db.query(
      `UPDATE alerts SET status = 'triggered', triggered_at = NOW()
       WHERE id = $1 AND status = 'active' RETURNING user_id, symbol`,
      [t.alert_id]
    );
    if (upd.rowCount === 1) {
      const payload = JSON.stringify({ alert_id: t.alert_id, user_id: t.user_id, symbol: t.symbol, price: t.price, ts: t.ts });
      await db.query(
        `INSERT INTO notifications (alert_id, user_id, payload, status, price_ts)
         VALUES ($1, $2, $3::jsonb, 'pending', $4) ON CONFLICT (alert_id) DO NOTHING`,
        [t.alert_id, t.user_id ?? upd.rows[0].user_id, payload, t.ts]
      );
    }
    await db.query('COMMIT');
  } catch (err) {
    await db.query('ROLLBACK');
    throw err;
  } finally {
    db.release();
  }
}

async function sendPending() {
  const { rows } = await pool.query(
    `SELECT id, alert_id, user_id, payload, price_ts FROM notifications WHERE status = 'pending' ORDER BY id LIMIT 50`
  );
  for (const row of rows) {
    console.log(`[NOTIFY] user=${row.user_id} alert=${row.alert_id} payload=${JSON.stringify(row.payload)}`);
    const sentAt = Date.now();
    const upd = await pool.query(`UPDATE notifications SET status = 'sent', sent_at = NOW() WHERE id = $1 AND status = 'pending'`, [row.id]);
    if (upd.rowCount === 1 && row.price_ts) console.log(`[LATENCY] alert_id=${row.alert_id} latency=${sentAt - Number(row.price_ts)}ms`);
  }
}

async function handle(message) {
  let trigger;
  try {
    trigger = JSON.parse(message.value.toString());
    if (!trigger.alert_id) throw new Error('missing alert_id');
  } catch (err) {
    return sendToDlq(message, `invalid message: ${err.message}`);
  }
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      await processTrigger(trigger);
      return;
    } catch (err) {
      console.error(`[kafka-notifier] attempt ${attempt}/3 failed: ${err.message}`);
      if (attempt === 3) return sendToDlq(message, err.message);
      await sleep(attempt * 1000);
    }
  }
}

async function sendToDlq(message, reason) {
  await producer.send({
    topic: 'alerts.dlq',
    messages: [{ key: message.key, value: message.value, headers: { error: String(reason) } }],
  });
  console.error(`[kafka-notifier] sent to alerts.dlq: ${reason}`);
}

async function main() {
  await ensureTopics();
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'alerts.triggered', fromBeginning: true });
  setInterval(() => sendPending().catch((e) => console.error('[kafka-notifier] send failed:', e.message)), 1000);
  console.log('[kafka-notifier] listening on alerts.triggered');

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      await handle(message);
      await sendPending();
      await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);
    },
  });
}

main().catch((err) => {
  console.error('[kafka-notifier] fatal:', err);
  process.exit(1);
});
