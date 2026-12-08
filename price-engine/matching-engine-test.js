
const Redis = require("ioredis");

const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

const PRICE_STREAM = "prices:matchtest";
const TRIGGER_STREAM = "triggers:matchtest";
const GROUP = "matching-test-group";
const CONSUMER = "matching-test-consumer";

async function matchPrice(symbol, price, priceTs) {
  const aboveKey = `alerts:${symbol}:above`;
  const belowKey = `alerts:${symbol}:below`;

  const [above, below] = await Promise.all([
    redis.zrangebyscore(aboveKey, "-inf", price),
    redis.zrangebyscore(belowKey, price, "+inf"),
  ]);

  const matches = [
    ...above.map((id) => ({ id, direction: "above" })),
    ...below.map((id) => ({ id, direction: "below" })),
  ];

  for (const alert of matches) {
    const key =
      alert.direction === "above" ? aboveKey : belowKey;

    const result = await redis.eval(
      `
      if redis.call("ZREM", KEYS[1], ARGV[1]) == 1 then
        return redis.call(
          "XADD", KEYS[2], "*",
          "alert_id", ARGV[1],
          "symbol", ARGV[2],
          "price", ARGV[3],
          "ts", ARGV[4]
        )
      end
      return nil
      `,
      2,
      key,
      TRIGGER_STREAM,
      alert.id,
      symbol,
      String(price),
      String(priceTs)
    );

    if (result) {
      console.log(`TRIGGER CREATED: ${alert.id}`);
    }
  }

  console.log(`Matched: ${matches.length}`);
}

async function main() {
  await redis.xgroup(
    "CREATE",
    PRICE_STREAM,
    GROUP,
    "0",
    "MKSTREAM"
  );

  console.log("Test Matching Engine started...");

  while (true) {
    const result = await redis.xreadgroup(
      "GROUP",
      GROUP,
      CONSUMER,
      "COUNT",
      10,
      "BLOCK",
      5000,
      "STREAMS",
      PRICE_STREAM,
      ">"
    );

    if (!result) continue;

    for (const [, entries] of result) {
      for (const [id, fields] of entries) {
        try {
          const data = {};

          for (let i = 0; i < fields.length; i += 2) {
            data[fields[i]] = fields[i + 1];
          }

          await matchPrice(
            data.symbol,
            Number(data.price),
            data.ts
          );

          await redis.xack(PRICE_STREAM, GROUP, id);
        } catch (error) {
          console.error(error.message);
        }
      }
    }
  }
}

main().catch(console.error);
