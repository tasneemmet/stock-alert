
const Redis = require("ioredis");
const { performance } = require("node:perf_hooks");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

const STREAM_NAME = "prices";
const GROUP_NAME = "matching-engine";
const CONSUMER_NAME = "engine-hash-benchmark";

async function matchHashAlerts(symbol, currentPrice) {
  const startTime = performance.now();

  const key = `alerts:hash:${symbol}`;
  const alerts = await redis.hgetall(key);

  let checkedAlerts = 0;
  let matchedAlerts = 0;

  for (const alertData of Object.values(alerts)) {
    const alert = JSON.parse(alertData);
    checkedAlerts++;

    const isTriggered =
      (alert.direction === "above" &&
        currentPrice >= Number(alert.target_price)) ||
      (alert.direction === "below" &&
        currentPrice <= Number(alert.target_price));

    if (isTriggered) {
      matchedAlerts++;
    }
  }

  const elapsedTime = performance.now() - startTime;

  console.log(
    `HASH BENCHMARK | Symbol: ${symbol} | Checked: ${checkedAlerts} | Matched: ${matchedAlerts} | Time: ${elapsedTime.toFixed(2)} ms`
  );
}

async function readPrices() {
  console.log("Hash Benchmark Started...");
  console.log("Mode: READ AND COMPARE ONLY");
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

          await matchHashAlerts(symbol, currentPrice);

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
