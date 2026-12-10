// B1 + B2: matching engine as a Kafka consumer group.
// Reads "prices", finds alerts that were crossed in the Redis Sorted Sets and publishes
// them to "alerts.triggered". Several instances can run in the same group (B5).
const { Kafka } = require('kafkajs');
const Redis = require('ioredis');
const { BROKER, ensureTopics } = require('./topics');

const ME = process.env.HOSTNAME || 'engine';
const redis = new Redis(process.env.REDIS_URL || 'redis://redis:6379');
const kafka = new Kafka({ clientId: `engine-${ME}`, brokers: [BROKER] });
const consumer = kafka.consumer({ groupId: 'matching-engine', sessionTimeout: 10000, heartbeatInterval: 3000 });
const producer = kafka.producer();

async function handlePrice({ symbol, price, ts }) {
  const aboveKey = `alerts:${symbol}:above`;
  const belowKey = `alerts:${symbol}:below`;
  const crossed = [
    ...(await redis.zrangebyscore(aboveKey, '-inf', price)).map((id) => [aboveKey, id]),
    ...(await redis.zrangebyscore(belowKey, price, '+inf')).map((id) => [belowKey, id]),
  ];

  for (const [key, id] of crossed) {
    const userId = await redis.hget(`alert:${id}`, 'user_id');
    if (!userId) {
      console.error(`[engine ${ME}] alert ${id} has no user_id in Redis, skipped`);
      continue;
    }
    // Publish first, then remove: a crash in between only causes a duplicate trigger,
    // which the notifier ignores (conditional UPDATE).
    await producer.send({
      topic: 'alerts.triggered',
      messages: [{ key: String(id), value: JSON.stringify({ alert_id: id, user_id: userId, symbol, price, ts }) }],
    });
    await redis.zrem(key, id);
    console.log(`[engine ${ME}] triggered alert ${id} (${symbol} @ ${price})`);
  }
}

async function main() {
  await ensureTopics();
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'prices', fromBeginning: false });
  console.log(`[engine ${ME}] joined consumer group "matching-engine"`);
  // The offset is committed only after eachMessage finished successfully.
  await consumer.run({
    eachMessage: async ({ message }) => handlePrice(JSON.parse(message.value.toString())),
  });
}

main().catch((err) => {
  console.error(`[engine ${ME}] fatal:`, err);
  process.exit(1);
});
