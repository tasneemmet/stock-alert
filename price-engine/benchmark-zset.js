
const Redis = require("ioredis");
const { performance } = require("node:perf_hooks");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

async function runBenchmark() {
  const symbol = "TEST";
  const price = 200;
  const runs = 5;

  const aboveKey = `alerts:${symbol}:above`;
  const belowKey = `alerts:${symbol}:below`;

  const times = [];

  console.log("Sorted Set Benchmark - 5 Runs");

  try {
    for (let i = 1; i <= runs; i++) {
      const start = performance.now();

      const [above, below] = await Promise.all([
        redis.zrangebyscore(aboveKey, "-inf", price),
        redis.zrangebyscore(belowKey, price, "+inf"),
      ]);

      const elapsed = performance.now() - start;
      const matched = above.length + below.length;

      times.push(elapsed);

      console.log(
        `Run ${i}: ${elapsed.toFixed(2)} ms | Matched: ${matched}`
      );
    }

    const average =
      times.reduce((sum, time) => sum + time, 0) / times.length;

    console.log("------------------------------");
    console.log(`Average: ${average.toFixed(2)} ms`);

  } finally {
    await redis.quit();
  }
}

runBenchmark().catch(console.error);
