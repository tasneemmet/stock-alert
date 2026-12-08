
const Redis = require("ioredis");
const { performance } = require("node:perf_hooks");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

const STREAM = "prices:loadtest";
const GROUP = "matching-engine-loadtest";
const CONSUMER = "loadtest-1";

const SYMBOL = "LOADTEST";
const PRICE = 200;

const RATE = 5000;
const DURATION_SECONDS = 10;
const BATCH_SIZE = 1000;

const ABOVE_KEY = `alerts:${SYMBOL}:above`;
const BELOW_KEY = `alerts:${SYMBOL}:below`;

let produced = 0;
let processed = 0;
let totalMatches = 0;
let totalMatchTime = 0;
let totalLatency = 0;
let maxLatency = 0;
let minLatency = Infinity;
let producerFinished = false;

const sleep = (ms) =>
  new Promise((resolve) => setTimeout(resolve, ms));

async function prepareTest() {
  console.log("Preparing isolated load test...");

  // Delete only dedicated load-test keys.
  await redis.del(STREAM, ABOVE_KEY, BELOW_KEY);

  const pipeline = redis.pipeline();

  // 10,000 alerts above 200.
  // 10,000 alerts below 200.
  // At price 200, neither group should match.
  for (let i = 1; i <= 10000; i++) {
    pipeline.zadd(ABOVE_KEY, 250, `above-${i}`);
    pipeline.zadd(BELOW_KEY, 150, `below-${i}`);
  }

  await pipeline.exec();

  await redis.xgroup(
    "CREATE",
    STREAM,
    GROUP,
    "0",
    "MKSTREAM"
  );

  console.log("20,000 test alerts prepared.");
  console.log("Existing TEST data was not touched.\n");
}

async function producePrices() {
  const totalMessages = RATE * DURATION_SECONDS;
  const totalBatches = Math.ceil(totalMessages / BATCH_SIZE);

  console.log(`Producing ${RATE} updates/sec...`);

  const start = performance.now();

  for (let batch = 0; batch < totalBatches; batch++) {
    const pipeline = redis.pipeline();

    const count = Math.min(
      BATCH_SIZE,
      totalMessages - produced
    );

    for (let i = 0; i < count; i++) {
      pipeline.xadd(
        STREAM,
        "*",
        "symbol",
        SYMBOL,
        "price",
        String(PRICE),
        "ts",
        String(Date.now())
      );
    }

    await pipeline.exec();
    produced += count;

    const targetTime = start + (produced / RATE) * 1000;
    const remaining = targetTime - performance.now();

    if (remaining > 0) {
      await sleep(remaining);
    }
  }

  const duration = (performance.now() - start) / 1000;

  producerFinished = true;

  console.log(
    `Producer finished: ${produced} updates in ${duration.toFixed(2)} sec`
  );

  console.log(
    `Actual production rate: ${(produced / duration).toFixed(0)} updates/sec\n`
  );
}

async function consumePrices() {
  console.log("Matching consumer started...\n");

  while (!producerFinished || processed < produced) {
    const result = await redis.xreadgroup(
      "GROUP",
      GROUP,
      CONSUMER,
      "COUNT",
      100,
      "BLOCK",
      1000,
      "STREAMS",
      STREAM,
      ">"
    );

    if (!result) continue;

    for (const [, entries] of result) {
      const pipeline = redis.pipeline();

      for (const [id] of entries) {
        pipeline.zrangebyscore(ABOVE_KEY, "-inf", PRICE);
        pipeline.zrangebyscore(BELOW_KEY, PRICE, "+inf");
        pipeline.xack(STREAM, GROUP, id);
      }

      const batchStart = performance.now();
      const responses = await pipeline.exec();
      const batchTime = performance.now() - batchStart;

      for (let i = 0; i < entries.length; i++) {
        const above = responses[i * 3][1];
        const below = responses[i * 3 + 1][1];

        if (!above || !below) {
          throw new Error("Redis matching command failed");
        }

        totalMatches += above.length + below.length;

        const fields = entries[i][1];
        const data = {};

        for (let j = 0; j < fields.length; j += 2) {
          data[fields[j]] = fields[j + 1];
        }

        const latency = Date.now() - Number(data.ts);

        totalLatency += latency;
        maxLatency = Math.max(maxLatency, latency);
        minLatency = Math.min(minLatency, latency);

        processed++;
      }

      totalMatchTime += batchTime;
    }
  }
}

async function main() {
  try {
    await prepareTest();

    const testStart = performance.now();

    await Promise.all([
      producePrices(),
      consumePrices(),
    ]);

    const elapsed = (performance.now() - testStart) / 1000;

    console.log("\n========== LOAD TEST RESULTS ==========");
    console.log(`Produced: ${produced}`);
    console.log(`Processed: ${processed}`);

    console.log(
      `Processing rate: ${(processed / elapsed).toFixed(0)} updates/sec`
    );

    console.log(
      `Average pipelined Redis time per message: ${(totalMatchTime / processed).toFixed(3)} ms`
    );

    console.log(
      `Average arrival-to-match latency: ${(totalLatency / processed).toFixed(2)} ms`
    );

    console.log(`Maximum latency: ${maxLatency} ms`);
    console.log(`Minimum latency: ${minLatency} ms`);
    console.log(`Total matched alerts: ${totalMatches}`);
    console.log(`Test duration: ${elapsed.toFixed(2)} sec`);
    console.log("=======================================\n");

    await redis.quit();
  } catch (error) {
    console.error("Load test failed:", error);
    await redis.quit();
    process.exit(1);
  }
}

main();
