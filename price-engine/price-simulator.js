
const Redis = require("ioredis");
const { performance } = require("node:perf_hooks");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

const TOTAL_STOCKS = 5000;
const BATCH_SIZE = 200;
const PHASE_DURATION = 10_000;

const stocks = {};

for (let i = 1; i <= TOTAL_STOCKS; i++) {
  const symbol = `STOCK${String(i).padStart(4, "0")}`;
  stocks[symbol] = Number((50 + Math.random() * 450).toFixed(2));
}

const symbols = Object.keys(stocks);

function generateNewPrice(currentPrice) {
  const change = (Math.random() - 0.5) * 2;
  return Number(Math.max(0.01, currentPrice + change).toFixed(2));
}

async function publishBatch(batchSymbols) {
  const pipeline = redis.pipeline();

  for (const symbol of batchSymbols) {
    stocks[symbol] = generateNewPrice(stocks[symbol]);

    pipeline.xadd(
      "prices",
      "*",
      "symbol", symbol,
      "price", stocks[symbol].toFixed(2),
      "ts", Date.now().toString()
    );
  }

  const results = await pipeline.exec();

  for (const [error] of results) {
    if (error) throw error;
  }
}

let isRunning = true;
let cursor = 0;

process.on("SIGINT", () => {
  console.log("\nStopping simulator...");
  isRunning = false;
});

async function runPhase(targetRate, duration, phaseName) {
  console.log(`\n${phaseName}`);
  console.log(`Target rate: ${targetRate} updates/second`);
  console.log(`Duration: ${duration / 1000} seconds`);

  const phaseStart = performance.now();
  let measurementStart = phaseStart;
  let totalUpdates = 0;

  while (
    isRunning &&
    performance.now() - phaseStart < duration
  ) {
    const cycleStart = performance.now();
    const elapsed = cycleStart - phaseStart;

    const remainingTime = duration - elapsed;

    const updatesThisCycle = Math.min(
      targetRate,
      Math.max(0, Math.floor(
        targetRate * Math.min(1000, remainingTime) / 1000
      ))
    );

    let remainingUpdates = updatesThisCycle;

    while (remainingUpdates > 0 && isRunning) {
      const batchSize = Math.min(BATCH_SIZE, remainingUpdates);
      const batchSymbols = [];

      for (let i = 0; i < batchSize; i++) {
        batchSymbols.push(symbols[cursor]);
        cursor = (cursor + 1) % TOTAL_STOCKS;
      }

      await publishBatch(batchSymbols);

      totalUpdates += batchSize;
      remainingUpdates -= batchSize;
    }

    const now = performance.now();

    if (now - measurementStart >= 1000) {
      const actualRate = Math.round(
        (totalUpdates / (now - measurementStart)) * 1000
      );

      console.log(`Actual throughput: ${actualRate} updates/sec`);

      totalUpdates = 0;
      measurementStart = now;
    }

    const cycleElapsed = performance.now() - cycleStart;
    const waitTime = 1000 - cycleElapsed;

    if (waitTime > 0 && isRunning) {
      await new Promise(resolve => setTimeout(resolve, waitTime));
    }
  }

  const totalElapsed = performance.now() - phaseStart;

  console.log(
    `${phaseName} finished. Total duration: ${(totalElapsed / 1000).toFixed(2)} sec`
  );
}

async function startSimulator() {
  try {
    console.log("Price Simulator Started...");
    console.log(`Total stocks: ${TOTAL_STOCKS}`);

    await runPhase(2000, PHASE_DURATION, "Phase 1");

    if (isRunning) {
      console.log("\nIncreasing update rate...");
      await runPhase(5000, PHASE_DURATION, "Phase 2");
    }
  } catch (error) {
    console.error("Simulator error:", error.message);
  } finally {
    isRunning = false;
    await redis.quit();
    console.log("\nSimulator stopped.");
  }
}

startSimulator();
