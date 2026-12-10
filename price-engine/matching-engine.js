
const Redis = require("ioredis");

const redis = new Redis(process.env.REDIS_URL || "redis://127.0.0.1:6379");

const STREAM_NAME = "prices";
const TRIGGERS_STREAM = "triggers";
const GROUP_NAME = "matching-engine";
const CONSUMER_NAME = "engine-1";

const PUBLISH_TRIGGER_SCRIPT = `
  local user_id = redis.call("HGET", KEYS[3], "user_id")

  if not user_id then
    return "ERR_NO_USER"
  end

  if redis.call("ZREM", KEYS[1], ARGV[1]) == 1 then
    return redis.call(
      "XADD", KEYS[2], "*",
      "alert_id", ARGV[1],
      "user_id", user_id,
      "symbol", ARGV[2],
      "price", ARGV[3],
      "ts", ARGV[4]
    )
  end

  return nil
`;

async function matchZsetAlerts(symbol, currentPrice, priceTs) {
  const aboveKey = `alerts:${symbol}:above`;
  const belowKey = `alerts:${symbol}:below`;

  const [aboveAlerts, belowAlerts] = await Promise.all([
    redis.zrangebyscore(aboveKey, "-inf", currentPrice),
    redis.zrangebyscore(belowKey, currentPrice, "+inf"),
  ]);

  const matches = [
    ...aboveAlerts.map((id) => ({ id, key: aboveKey })),
    ...belowAlerts.map((id) => ({ id, key: belowKey })),
  ];

  let sent = 0;

  for (const alert of matches) {
    try {
      const result = await redis.eval(
        PUBLISH_TRIGGER_SCRIPT,
        3,
        alert.key,
        TRIGGERS_STREAM,
        `alert:${alert.id}`,
        alert.id,
        symbol,
        String(currentPrice),
        String(priceTs)
      );

      if (result === "ERR_NO_USER") {
        console.warn(`SKIPPED | Alert ${alert.id} has no alert:{id} hash (user_id missing)`);
      } else if (result) {
        sent++;
        console.log(`TRIGGER CREATED | Alert: ${alert.id}`);
      }
    } catch (error) {
      // one bad alert must not block the others at this price
      console.error(`Alert ${alert.id} failed:`, error.message);
    }
  }

  console.log(
    `MATCHING RESULT | Symbol: ${symbol} | Candidates: ${matches.length} | Triggers Sent: ${sent}`
  );
}

async function readPrices() {
  try {
    await redis.xgroup(
      "CREATE",
      STREAM_NAME,
      GROUP_NAME,
      "0",
      "MKSTREAM"
    );
  } catch (error) {
    if (!error.message.includes("BUSYGROUP")) {
      throw error;
    }
  }

  console.log("Matching Engine Started...");
  console.log("Matching Mode: ZSET");
  console.log("Trigger Publishing: ENABLED");
  console.log("Atomic Duplicate Prevention: ENABLED");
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
          const priceTs = data.ts || Date.now().toString();

          if (!symbol || !Number.isFinite(currentPrice)) {
            throw new Error("Invalid price message");
          }

          console.log(
            `Received | Symbol: ${symbol} | Price: ${currentPrice}`
          );

          await matchZsetAlerts(symbol, currentPrice, priceTs);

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
  console.error("Matching Engine Error:", error);
  await redis.quit();
  process.exit(1);
});
