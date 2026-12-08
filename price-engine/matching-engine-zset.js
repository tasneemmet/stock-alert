
const Redis = require("ioredis");
const { performance } = require("node:perf_hooks");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

const STREAM_NAME = "prices";
const GROUP_NAME = "matching-engine";
const CONSUMER_NAME = "engine-zset-benchmark";

async function matchZsetAlerts(symbol, currentPrice) {
  const startTime = performance.now();

  const aboveKey = `alerts:${symbol}:above`;
  const belowKey = `alerts:${symbol}:below`;

  const [aboveAlerts, belowAlerts] = await Promise.all([
    redis.zrangebyscore(aboveKey, "-inf", currentPrice),
    redis.zrangebyscore(belowKey, currentPrice, "+inf"),
  ]);

  const matchedAlerts = aboveAlerts.length + belowAlerts.length;

  const elapsedTime = performance.now() - startTime;

  console.log(
    `ZSET BENCHMARK | Symbol: ${symbol} | Matched: ${matchedAlerts} | Time: ${elapsedTime.toFixed(2)} ms`
  );
}

async function readPrices() {
  console.log("Sorted Set Benchmark Started...");
  console.log("Mode: RANGE SEARCH ONLY");
  console.log("Trigger publishing: DISABLED");
  console.log("Waiting for price updates...\n");

  while (true) {
    const messages = await redis.xreadgroup(
      "GROUP",
      GROUP_NAME,
      CONSUMER_NAME,
      "COUNT",
      100,
      "BLOCK",
      5000,
      "STREAMS",
      STREAM_NAME,
      ">"
    );

    if (!messages) continue;

    for (const [, entries] of messages) {
      for (const [id, fields] of entries) {
        try {
          const data = {};

          for (let i = 0; i < fields.length; i += 2) {
            data[fields[i]] = fields[i + 1];
          }

          const symbol = data.symbol;
          const currentPrice = Number(data.price);

          if (!symbol || !Number.isFinite(currentPrice)) {
            throw new Error("Invalid price message");
          }

          console.log(
            `Received: ${symbol} | Price: ${currentPrice}`
          );

          await matchZsetAlerts(symbol, currentPrice);

          await redis.xack(STREAM_NAME, GROUP_NAME, id);

        } catch (error) {
          console.error(
            `Error processing message ${id}:`,
            error.message
          );
        }
      }
    }
  }
}

readPrices().catch(async (error) => {
  console.error("Benchmark Error:", error);
  await redis.quit();
  process.exit(1);
});
