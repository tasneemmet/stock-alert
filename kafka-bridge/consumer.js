// B3 consumer: reads alerts.created from Kafka and writes the alerts into Redis (Sorted Set).
const { Kafka } = require('kafkajs');
const Redis = require('ioredis');

const TOPIC = process.env.KAFKA_TOPIC || 'alerts.created';
const kafka = new Kafka({ clientId: 'redis-writer', brokers: [process.env.KAFKA_BROKER || 'kafka:9092'] });
const consumer = kafka.consumer({ groupId: 'redis-writer' });
const redis = new Redis(process.env.REDIS_URL || 'redis://redis:6379');

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });
  console.log(`[consumer] listening on ${TOPIC}`);

  await consumer.run({
    eachMessage: async ({ message }) => {
      const a = JSON.parse(message.value.toString());
      // Repeating a message is harmless: HSET and ZADD overwrite the same entry.
      await redis.hset(`alert:${a.id}`, 'user_id', a.user_id);
      await redis.zadd(`alerts:${a.symbol}:${a.direction}`, Number(a.target_price), String(a.id));
      console.log(`[consumer] alert ${a.id} written to Redis (${a.symbol} ${a.direction} ${a.target_price})`);
    },
  });
}

main().catch((err) => {
  console.error('[consumer] fatal:', err);
  process.exit(1);
});
