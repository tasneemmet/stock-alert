
const Redis = require("ioredis");
const { performance } = require("perf_hooks");

const redis = new Redis();
const producerRedis = new Redis();

const SYMBOL = "LOAD100K";
const ALERT_COUNT = 100000;
const PRICE_UPDATES = 20;
const UPDATE_INTERVAL_MS = 100;

const sleep = (ms) =>
  new Promise((resolve) => setTimeout(resolve, ms));

function percentile(values, p) {
  if (!values.length) return 0;

  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.ceil(p * sorted.length) - 1];
}

function histogram(values) {
  const buckets = [
    ["< 10 ms", 0, 10],
    ["10–50 ms", 10, 50],
    ["50–100 ms", 50, 100],
    ["100–250 ms", 100, 250],
    ["250–500 ms", 250, 500],
    ["500–1000 ms", 500, 1000],
    [">= 1000 ms", 1000, Infinity],
  ];

  for (const [label, min, max] of buckets) {
    const count = values.filter(
      (v) => v >= min && v < max
    ).length;

    console.log(`  ${label}: ${count}`);
  }
}

async function seedHash(key) {
  console.log("Seeding 100,000 Hash alerts...");

  let pipe = redis.pipeline();

  for (let i = 0; i < ALERT_COUNT; i++) {
    const alert = {
      symbol: SYMBOL,
      direction: i % 2 === 0 ? "above" : "below",
      targetPrice: 150 + (i % 100),
    };

    pipe.hset(key, `alert-${i}`, JSON.stringify(alert));

    if ((i + 1) % 1000 === 0) {
      await pipe.exec();
      pipe = redis.pipeline();
    }
  }

  await pipe.exec();
}

async function seedZset(aboveKey, belowKey) {
  console.log("Seeding 100,000 Sorted Set alerts...");

  let pipe = redis.pipeline();

  for (let i = 0; i < ALERT_COUNT; i++) {
    const target = 150 + (i % 100);
    const key = i % 2 === 0 ? aboveKey : belowKey;

    pipe.zadd(key, target, `alert-${i}`);

    if ((i + 1) % 1000 === 0) {
      await pipe.exec();
      pipe = redis.pipeline();
    }
  }

  await pipe.exec();
}

async function matchHash(key, price) {
  const alerts = await redis.hgetall(key);
  const matched = [];

  for (const [id, raw] of Object.entries(alerts)) {
    const alert = JSON.parse(raw);

    if (
      (alert.direction === "above" &&
        price >= alert.targetPrice) ||
      (alert.direction === "below" &&
        price <= alert.targetPrice)
    ) {
      matched.push(id);
    }
  }

  if (matched.length) {
    await redis.hdel(key, ...matched);
  }

  return matched.length;
}

async function matchZset(aboveKey, belowKey, price) {
  const [above, below] = await Promise.all([
    redis.zrangebyscore(aboveKey, "-inf", price),
    redis.zrangebyscore(belowKey, price, "+inf"),
  ]);

  const pipe = redis.pipeline();

  if (above.length) {
    pipe.zrem(aboveKey, ...above);
  }

  if (below.length) {
    pipe.zrem(belowKey, ...below);
  }

  if (above.length || below.length) {
    await pipe.exec();
  }

  return above.length + below.length;
}

async function runMode(mode) {
  console.log(`\n========== ${mode.toUpperCase()} TEST ==========`);

  const hashKey = `alerts:advanced:${SYMBOL}:hash`;
  const aboveKey = `alerts:advanced:${SYMBOL}:above`;
  const belowKey = `alerts:advanced:${SYMBOL}:below`;

  const stream = `prices:advanced:${SYMBOL}:${mode}`;
  const group = `advanced-engine-${mode}`;

  // Clear only keys belonging to this test.
  await redis.del(hashKey, aboveKey, belowKey, stream);

  if (mode === "hash") {
    await seedHash(hashKey);
  } else {
    await seedZset(aboveKey, belowKey);
  }

  await redis.xgroup(
    "CREATE",
    stream,
    group,
    "0",
    "MKSTREAM"
  );

  const latencies = [];

  let busyMs = 0;
  let processed = 0;
  let matchedTotal = 0;

  const cpuStart = process.cpuUsage();
  const wallStart = performance.now();

  const consumer = (async () => {
    while (true) {
      const response = await redis.xreadgroup(
        "GROUP",
        group,
        `consumer-${mode}`,
        "COUNT",
        1,
        "BLOCK",
        10,
        "STREAMS",
        stream,
        ">"
      );

      if (!response) continue;

      const messages = response[0][1];

      for (const [id, fields] of messages) {
        const data = {};

        for (let i = 0; i < fields.length; i += 2) {
          data[fields[i]] = fields[i + 1];
        }

        if (data.done === "1") {
          await redis.xack(stream, group, id);
          return;
        }

        const start = performance.now();

        const matched =
          mode === "hash"
            ? await matchHash(hashKey, Number(data.price))
            : await matchZset(
                aboveKey,
                belowKey,
                Number(data.price)
              );

        await redis.xack(stream, group, id);

        busyMs += performance.now() - start;

        matchedTotal += matched;
        processed++;

        latencies.push(Date.now() - Number(data.ts));
      }
    }
  })();

  // Send the same price updates in both test modes.
  for (let i = 0; i < PRICE_UPDATES; i++) {
    await sleep(UPDATE_INTERVAL_MS);

    const price = 190 + i;

    await producerRedis.xadd(
      stream,
      "*",
      "symbol",
      SYMBOL,
      "price",
      String(price),
      "ts",
      String(Date.now())
    );
  }

  await producerRedis.xadd(stream, "*", "done", "1");

  await consumer;

  const elapsedMs = performance.now() - wallStart;
  const cpuEnd = process.cpuUsage(cpuStart);

  const cpuMs =
    (cpuEnd.user + cpuEnd.system) / 1000;

  const avgLatency =
    latencies.reduce((a, b) => a + b, 0) /
    (latencies.length || 1);

  console.log("\n--- RESULTS ---");

  console.log(`Alerts: ${ALERT_COUNT}`);
  console.log(`Price updates processed: ${processed}`);
  console.log(`Matched alerts: ${matchedTotal}`);

  console.log(
    `Total time: ${(elapsedMs / 1000).toFixed(2)} seconds`
  );

  console.log(
    `Throughput: ${(processed / (elapsedMs / 1000)).toFixed(2)} updates/sec`
  );

  console.log(
    `Matching Time Utilization: ${(
      (busyMs / elapsedMs) *
      100
    ).toFixed(2)}%`
  );

  console.log(
    `Process CPU usage: ${(
      (cpuMs / elapsedMs) *
      100
    ).toFixed(2)}%`
  );

  console.log(
    `Average latency: ${avgLatency.toFixed(2)} ms`
  );

  console.log(
    `P50 latency: ${percentile(latencies, 0.5).toFixed(2)} ms`
  );

  console.log(
    `P95 latency: ${percentile(latencies, 0.95).toFixed(2)} ms`
  );

  console.log(
    `P99 latency: ${percentile(latencies, 0.99).toFixed(2)} ms`
  );

  console.log("\nLatency Histogram:");
  histogram(latencies);
}

async function main() {
  try {
    await runMode("hash");
    await runMode("zset");

    console.log("\nBoth tests completed.");
  } catch (error) {
    console.error("Test failed:", error);
  } finally {
    await Promise.all([
      redis.quit(),
      producerRedis.quit(),
    ]);
  }
}

main();
