
const Redis = require("ioredis");
const { performance } = require("node:perf_hooks");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

async function runBenchmark() {
  const key = "alerts:hash:TEST";
  const price = 200;
  const runs = 5;

  const times = [];

  console.log("Hash Benchmark - 5 Runs");

  try {
    for (let i = 1; i <= runs; i++) {
      const start = performance.now();

      const alerts = await redis.hgetall(key);

      let matched = 0;

      for (const alertData of Object.values(alerts)) {
        const alert = JSON.parse(alertData);

        const isTriggered =
          (alert.direction === "above" &&
            price >= Number(alert.target_price)) ||
          (alert.direction === "below" &&
            price <= Number(alert.target_price));

        if (isTriggered) matched++;
      }

      const elapsed = performance.now() - start;
      times.push(elapsed);

      console.log(
        `Run ${i}: ${elapsed.toFixed(2)} ms | Checked: ${Object.keys(alerts).length} | Matched: ${matched}`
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
