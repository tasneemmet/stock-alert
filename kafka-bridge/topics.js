const { Kafka } = require('kafkajs');

const BROKER = process.env.KAFKA_BROKER || 'kafka:9092';

// prices has 12 partitions (key = symbol) so engine instances can share the work (B1).
const TOPICS = [
  { topic: 'prices', numPartitions: 12 },
  { topic: 'alerts.triggered', numPartitions: 3 },
  { topic: 'alerts.dlq', numPartitions: 1 },
];

async function ensureTopics() {
  const admin = new Kafka({ clientId: 'topic-admin', brokers: [BROKER] }).admin();
  await admin.connect();
  try {
    await admin.createTopics({ waitForLeaders: true, topics: TOPICS }); // existing topics are left alone
  } finally {
    await admin.disconnect();
  }
}

module.exports = { BROKER, ensureTopics };
