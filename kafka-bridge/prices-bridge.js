// B1: copies prices from the Redis stream "prices" to the Kafka topic "prices" (key = symbol).
const { Kafka } = require('kafkajs');
const Redis = require('ioredis');
const { BROKER, ensureTopics } = require('./topics');

const redis = new Redis(process.env.REDIS_URL || 'redis://redis:6379');
const producer = new Kafka({ clientId: 'prices-bridge', brokers: [BROKER] }).producer();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  await ensureTopics();
  await producer.connect();
  console.log('[prices-bridge] Redis stream "prices" -> Kafka topic "prices" (12 partitions)');

  let lastId = '$';
  let total = 0;
  while (true) {
    try {
      const res = await redis.xread('BLOCK', 1000, 'COUNT', 500, 'STREAMS', 'prices', lastId);
      if (!res) continue;
      const entries = res[0][1];
      const messages = entries.map(([, f]) => {
        const o = {};
        for (let i = 0; i < f.length; i += 2) o[f[i]] = f[i + 1];
        return { key: o.symbol, value: JSON.stringify({ symbol: o.symbol, price: Number(o.price), ts: Number(o.ts) }) };
      });
      await producer.send({ topic: 'prices', messages });
      lastId = entries[entries.length - 1][0]; // only move on after Kafka accepted the batch
      total += messages.length;
      if (total % 1000 < messages.length) console.log(`[prices-bridge] forwarded ${total} prices`);
    } catch (err) {
      console.error('[prices-bridge] retrying:', err.message);
      await sleep(1000);
    }
  }
}

main().catch((err) => {
  console.error('[prices-bridge] fatal:', err);
  process.exit(1);
});
