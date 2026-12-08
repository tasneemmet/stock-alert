
const Redis = require("ioredis");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

const SYMBOL = "TEST";
const TOTAL_ALERTS = 100000;

async function seedAlerts() {
  console.log("Preparing 100,000 Sorted Set alerts...");

  const aboveKey = `alerts:${SYMBOL}:above`;
  const belowKey = `alerts:${SYMBOL}:below`;

  await redis.del(aboveKey, belowKey);

  const pipeline = redis.pipeline();

  for (let i = 1; i <= TOTAL_ALERTS; i++) {
    const targetPrice = 150 + (i % 100);
    const direction = i % 2 === 0 ? "above" : "below";
    const key = direction === "above" ? aboveKey : belowKey;

    pipeline.zadd(key, targetPrice, String(i));

    if (i % 1000 === 0) {
      await pipeline.exec();
      pipeline.length = 0;
    }
  }

  if (pipeline.length > 0) {
    await pipeline.exec();
  }

  const aboveCount = await redis.zcard(aboveKey);
  const belowCount = await redis.zcard(belowKey);

  console.log(`Above alerts: ${aboveCount}`);
  console.log(`Below alerts: ${belowCount}`);
  console.log(`Total alerts: ${aboveCount + belowCount}`);

  await redis.quit();
}

seedAlerts().catch(async (error) => {
  console.error("Seeding error:", error);
  await redis.quit();
  process.exit(1);
});
