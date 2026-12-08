
const Redis = require("ioredis");

// Connect to Redis running in Docker
const redis = new Redis({
  host: "127.0.0.1",
  port: 6379,
});

async function testRedis() {
  try {
    // Test connection
    const result = await redis.ping();
    console.log("Redis response:", result);

    // Save a test value
    await redis.set("test:message", "Hello from Node.js!");

    // Read the test value
    const message = await redis.get("test:message");
    console.log("Stored message:", message);

  } catch (error) {
    console.error("Redis error:", error.message);
  } finally {
    redis.disconnect();
  }
}

testRedis();
