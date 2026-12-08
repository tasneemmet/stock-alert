
const Redis = require("ioredis");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

const SYMBOL = "TEST";
const TOTAL_ALERTS = 100000;
const KEY = `alerts:hash:${SYMBOL}`;

async function seedAlerts() {
  console.log("Preparing 100,000 Hash alerts...");

  // Clear old test alerts for this symbol
  await redis.del(KEY);

  const pipeline = redis.pipeline();

  for (let i = 1; i <= TOTAL_ALERTS; i++) {
    const alert = {
      target_price: 150 + (i % 100),
      direction: i % 2 === 0 ? "above" : "below",
      user_id: 1,
    };

    pipeline.hset(KEY, String(i), JSON.stringify(alert));

    if (i % 1000 === 0) {
      await pipeline.exec();
      pipeline.length = 0;
    }
  }

  if (pipeline.length > 0) {
    await pipeline.exec();
  }

  const total = await redis.hlen(KEY);

  console.log(`Finished! Total alerts: ${total}`);

  await redis.quit();
}

seedAlerts().catch(async (error) => {
  console.error("Seeding error:", error);
  await redis.quit();
  process.exit(1);
});
