// B3 producer: moves rows from the Postgres outbox to the Kafka topic alerts.created.
const { Kafka } = require('kafkajs');
const { Pool } = require('pg');

const TOPIC = process.env.KAFKA_TOPIC || 'alerts.created';
const kafka = new Kafka({ clientId: 'outbox-producer', brokers: [process.env.KAFKA_BROKER || 'kafka:9092'] });
const producer = kafka.producer();
const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function drainOnce() {
  const db = await pool.connect();
  try {
    await db.query('BEGIN');
    const { rows } = await db.query(
      `SELECT o.id, o.payload FROM outbox o
       JOIN alerts a ON a.id = o.alert_id AND a.status = 'active'
       WHERE o.processed_at IS NULL
       ORDER BY o.id LIMIT 100
       FOR UPDATE OF o SKIP LOCKED`
    );
    if (rows.length > 0) {
      await producer.send({
        topic: TOPIC,
        messages: rows.map((r) => ({
          key: String(r.payload.symbol),
          value: JSON.stringify(r.payload),
        })),
      });
      await db.query('UPDATE outbox SET processed_at = now() WHERE id = ANY($1::bigint[])', [rows.map((r) => r.id)]);
    }
    await db.query('COMMIT');
    return rows.length;
  } catch (err) {
    await db.query('ROLLBACK');
    throw err; // rows stay unprocessed and are retried
  } finally {
    db.release();
  }
}

async function main() {
  await producer.connect();
  console.log(`[producer] connected, publishing outbox rows to ${TOPIC}`);
  while (true) {
    try {
      const n = await drainOnce();
      if (n > 0) console.log(`[producer] published ${n} alert(s)`);
      else await sleep(300);
    } catch (err) {
      console.error('[producer] retrying:', err.message);
      await sleep(1000);
    }
  }
}

main().catch((err) => {
  console.error('[producer] fatal:', err);
  process.exit(1);
});
