# Real-Time Stock Price Alert System

## Architecture

```mermaid
flowchart LR
  U[User] --> API[Laravel API]
  API -->|alert + outbox row, one transaction| PG[(Postgres)]
  PG --> W[Outbox worker]
  W --> R[(Redis alerts)]
  S[Price simulator] --> P[prices stream]
  P --> E[Matching engine]
  R --> E
  E --> T[triggers stream]
  T --> N[Notifier]
  N --> PG
```

## T1: Redis Outage

| | Before (naive) | After (outbox) |
|---|---|---|
| API response while Redis is down | 500 | 201 |
| Result | Client retry created a duplicate alert | Alert reached Redis once after restart |

The transactional outbox pattern ensures that the alert and its outbox record are stored in the same PostgreSQL transaction. A background worker retries Redis synchronization when Redis becomes available again.

## Client Retries

The API supports an `Idempotency-Key` to prevent duplicate alert creation when clients retry requests.

- First request: `201 Created`
- Second request with the same key: `200 OK`
- Both requests return the same alert ID.

## T2: Matching Engine Performance Optimization

### Initial Benchmark: Hash vs Sorted Set

The initial benchmark compared Redis Hash and Redis Sorted Set using 100,000 alerts for the same stock symbol.

### Test Configuration

- Total alerts: 100,000
- Stock symbol: `TEST`
- Current price: 200
- Matching alerts: 51,000
- Benchmark runs: 5 for each data structure.

### Benchmark Results

| Metric | Redis Hash | Redis Sorted Set |
|---|---:|---:|
| Average processing time | 298.37 ms | 58.00 ms |
| Alerts checked | 100,000 | Range query |
| Alerts matched | 51,000 | 51,000 |

### Performance Improvement

- Sorted Set processing time: **58.00 ms**
- Hash processing time: **298.37 ms**
- Time reduction: **80.57%**
- Sorted Set was approximately **5.14 times faster** in this benchmark.

### Implementation

**Before – Redis Hash**

The engine retrieves all alerts for a symbol using `HGETALL`, parses every alert, and checks its target price.

This requires scanning all 100,000 alerts for each price update.

**After – Redis Sorted Sets**

Alerts are stored in two Sorted Sets for each stock symbol:

- `alerts:{symbol}:above`
- `alerts:{symbol}:below`

The engine uses `ZRANGEBYSCORE` to retrieve only alerts whose target prices have been crossed.

- Above alerts: `ZRANGEBYSCORE key -inf currentPrice`
- Below alerts: `ZRANGEBYSCORE key currentPrice +inf`

This avoids scanning every alert and reduces the measured processing time.

### Conclusion

Redis Sorted Sets performed significantly better than Redis Hash in the initial 100,000-alert benchmark, reducing the average matching time by approximately 80.57%.

*Note: These are local benchmark measurements, not end-to-end notification latency or sustained-load results.*

---

## Advanced Load Test: Hash vs Sorted Set with 100,000 Alerts

An additional benchmark was implemented to compare Hash and Sorted Set matching performance under the same price update workload.

Unlike the initial benchmark, this test processes multiple price updates through dedicated Redis Streams and measures matching latency, throughput, matching time utilization, and Node.js process CPU usage.

### Test Configuration

| Setting | Value |
|---|---|
| Total alerts per test | 100,000 |
| Stock symbol | `LOAD100K` |
| Above alerts | 50,000 |
| Below alerts | 50,000 |
| Target price range | 150–249 |
| Number of price updates | 20 |
| Price update interval | 100 ms |
| Price update range | 190–209 |
| Redis Stream | Dedicated stream per test mode |
| Consumer block timeout | 10 ms |

Both implementations use the same alert data and matching conditions.

**Above alerts:**

`currentPrice >= targetPrice`

**Below alerts:**

`currentPrice <= targetPrice`

Both tests use the same number of alerts, the same stock symbol, the same target prices, the same Above/Below distribution, and the same sequence of price updates.

### Data Structure Implementation

**Hash**

- Stores all alerts in one Redis Hash.
- Uses `HGETALL` to retrieve all 100,000 alerts for each price update.
- Parses and checks every alert.
- Removes matched alerts using `HDEL`.

**Sorted Set**

- Stores Above alerts and Below alerts in separate Sorted Sets.
- Uses `ZRANGEBYSCORE` to retrieve only alerts whose target prices satisfy the matching conditions.
- Removes matched alerts using `ZREM`.

### Advanced Benchmark Results

| Metric | Redis Hash | Redis Sorted Set |
|---|---:|---:|
| Alerts | 100,000 | 100,000 |
| Price updates processed | 20 | 20 |
| Matched alerts | 60,000 | 60,000 |
| Total execution time | 3.76 sec | 2.20 sec |
| Throughput | 5.31 updates/sec | 9.10 updates/sec |
| Matching Time Utilization | 96.26% | 26.76% |
| Node.js process CPU usage | 70.15% | 2.14% |
| Average latency | 205.75 ms | 31.95 ms |
| P50 latency | 193 ms | 8 ms |
| P95 latency | 229 ms | 58 ms |
| P99 latency | 432 ms | 97 ms |

### Latency Histogram

**Hash**

| Latency range | Number of updates |
|---|---:|
| < 10 ms | 0 |
| 10–50 ms | 0 |
| 50–100 ms | 0 |
| 100–250 ms | 19 |
| 250–500 ms | 1 |
| 500–1000 ms | 0 |
| >= 1000 ms | 0 |

**Sorted Set**

| Latency range | Number of updates |
|---|---:|
| < 10 ms | 10 |
| 10–50 ms | 0 |
| 50–100 ms | 10 |
| 100–250 ms | 0 |
| 250–500 ms | 0 |
| 500–1000 ms | 0 |
| >= 1000 ms | 0 |

### Performance Analysis

The Sorted Set implementation achieved better performance in this benchmark.

- **Throughput:** Sorted Set processed approximately 1.71 times more price updates per second.
- **Average latency:** Sorted Set reduced average latency by approximately 84.5%.
- **P50 latency:** Sorted Set achieved 8 ms compared with 193 ms for Hash.
- **P95 latency:** Sorted Set achieved 58 ms compared with 229 ms for Hash.
- **P99 latency:** Sorted Set achieved 97 ms compared with 432 ms for Hash.
- **Matching Time Utilization:** Sorted Set spent 26.76% of elapsed test time in matching and acknowledgement, compared with 96.26% for Hash.
- **Process CPU usage:** The Node.js process used 2.14% CPU with Sorted Set compared with 70.15% with Hash.

Hash retrieves and checks all alert records for every price update.

Sorted Set uses score-range queries to retrieve only alerts whose target prices satisfy the matching conditions. This reduces the amount of data that needs to be examined.

### Utilization Metrics

Two different utilization measurements are reported:

- **Matching Time Utilization:** Percentage of elapsed test time spent executing the matching operation and acknowledging the processed price message (`XACK`).
- **Process CPU usage:** CPU time consumed by the Node.js process relative to elapsed wall-clock time.

These metrics are not interchangeable. Matching Time Utilization measures the time spent in the measured matching-and-acknowledgement section, while process CPU usage estimates CPU consumption by the Node.js process.

### Conclusion

For this 100,000-alert, single-symbol benchmark with 20 price updates, Redis Sorted Set outperformed Redis Hash.

It achieved approximately 1.71 times higher throughput and reduced average latency by approximately 84.5%.

Sorted Set also required substantially less measured matching time and Node.js process CPU time in this test.

The results support using Redis Sorted Sets for efficient price-based alert matching when alerts need to be retrieved according to target-price ranges.

### Test Limitations

- Both implementations used the same alert count, stock symbol, target prices, directions, and price update sequence.
- The test used one stock symbol with 100,000 alerts.
- The test processed 20 price updates rather than a sustained high-volume workload.
- The latency measurement includes Redis Stream message waiting and matching execution time.
- Matching Time Utilization includes the matching operation and `XACK`, but excludes waiting inside `XREADGROUP`.
- Process CPU usage measures the Node.js process, not the entire machine or Redis server.
- Notification delivery and PostgreSQL updates were not included in this benchmark.
- Results are local measurements and do not guarantee production performance.

*Note: This advanced benchmark is separate from the initial five-run direct matching benchmark above. The two benchmarks use different test configurations and should be interpreted independently.*

---

## Matching Engine Load Test: Redis Pipelining

An isolated load test was implemented to evaluate Sorted Set range queries and Redis Stream processing under sustained price updates.

The test uses dedicated Redis keys and a separate stream:

- Stream: `prices:loadtest`
- Symbol: `LOADTEST`
- Active test alerts: 20,000
- Above alerts: 10,000
- Below alerts: 10,000
- Matching method: `ZRANGEBYSCORE`
- Processing optimization: Redis Pipelining
- Trigger publishing: Disabled

The test data is isolated from the existing `TEST` benchmark data.

### Initial Test: Individual Redis Commands

The first test used separate Redis operations for each price message.

| Metric | Result |
|---|---:|
| Target production rate | 2,000 updates/sec |
| Actual production rate | 2,002 updates/sec |
| Processing rate | 489 updates/sec |
| Messages produced | 20,000 |
| Messages processed | 20,000 |
| Average ZSET search time | 1.025 ms |
| Average arrival-to-match latency | 15,243.39 ms |
| Maximum latency | 31,367 ms |
| Test duration | 40.86 sec |

The initial implementation showed that sequential Redis operations created a processing bottleneck and caused messages to accumulate in the stream.

### Optimized Test: Redis Pipelining

Redis Pipelining was introduced to execute multiple range queries and acknowledgements in batches, reducing the overhead of individual Redis round trips.

#### Test at approximately 2,000 updates/sec

| Metric | Result |
|---|---:|
| Actual production rate | 2,002 updates/sec |
| Processing rate | 1,655 updates/sec |
| Messages produced | 20,000 |
| Messages processed | 20,000 |
| Average pipelined Redis time per message | 0.032 ms |
| Average arrival-to-match latency | 418.71 ms |
| Maximum latency | 796 ms |
| Test duration | 12.08 sec |

#### Test at approximately 5,000 updates/sec

After improving the producer scheduling to account for elapsed execution time, the test achieved a production rate close to the 5,000 updates/sec target.

| Metric | Result |
|---|---:|
| Target production rate | 5,000 updates/sec |
| Actual production rate | 4,972 updates/sec |
| Processing rate | 4,864 updates/sec |
| Messages produced | 50,000 |
| Messages processed | 50,000 |
| Average pipelined Redis time per message | 0.027 ms |
| Average arrival-to-match latency | 297.84 ms |
| Maximum latency | 1,122 ms |
| Minimum latency | 15 ms |
| Test duration | 10.28 sec |

### Performance Comparison

| Metric | Initial implementation | Pipelining at 2K | Pipelining at 5K |
|---|---:|---:|---:|
| Processing rate | 489/sec | 1,655/sec | 4,864/sec |
| Average latency | 15,243.39 ms | 418.71 ms | 297.84 ms |

Redis Pipelining increased the measured processing throughput significantly.

At the 5,000 updates/sec target, the test achieved approximately 4,864 processed updates/sec, with an average arrival-to-match latency of approximately 298 ms.

### Test Limitations

- The load test used isolated test data and a dedicated Redis Stream.
- The 20,000 test alerts were configured so that no alerts matched the test price of 200.
- Trigger publishing and notification delivery were disabled.
- The test measured price ingestion, Sorted Set range queries, and stream acknowledgement, not complete end-to-end notification delivery.
- The maximum latency at the 5,000 updates/sec test exceeded one second.

*Note: These are local measurements. Performance may vary depending on machine resources, Redis configuration, and workload.*

---

## Actual Matching and Trigger Publishing Test

An additional isolated test was implemented to verify that the Matching Engine can detect an alert whose target price has been reached and publish a trigger to a Redis Stream.

The test uses dedicated Redis keys and streams to avoid interfering with the existing benchmark and load-test data.

### Test Configuration

| Setting | Value |
|---|---|
| Test symbol | `MATCHTEST` |
| Alert ID | `match-test-1` |
| Alert direction | `above` |
| Target price | 200 |
| First incoming price | 210 |
| Second incoming price | 220 |
| Price stream | `prices:matchtest` |
| Trigger stream | `triggers:matchtest` |
| Alert storage | Redis Sorted Set |

### Matching Test

A test alert was inserted into:

`alerts:MATCHTEST:above`

The alert had a target price of 200.

When the Matching Engine received a price update of 210, it detected that the alert condition had been satisfied.

The engine then:

1. Retrieved matching alerts using `ZRANGEBYSCORE`.
2. Removed the matched alert from its Sorted Set.
3. Published a trigger to the dedicated `triggers:matchtest` stream.

The removal and trigger publishing were performed together using a Redis Lua script, making the operation atomic.

### Trigger Event

The trigger was verified in Redis using `XRANGE`.

The resulting event contained:

| Field | Value |
|---|---|
| `alert_id` | `match-test-1` |
| `symbol` | `MATCHTEST` |
| `price` | `210` |
| `ts` | Price arrival timestamp in milliseconds |

### Duplicate Prevention Test

A second price update of 220 was sent for the same symbol after the first trigger had been created.

Because the alert had already been removed from the Sorted Set, the second price update did not create another trigger.

The Matching Engine output was:

```text
Test Matching Engine started...
TRIGGER CREATED: match-test-1
Matched: 1
Matched: 0
```

The final trigger stream length was verified using `XLEN`:

```text
Total triggers: 1
```

### Test Results

| Test | Result |
|---|---|
| Detect alert at price 210 | Passed |
| Match target price of 200 | Passed |
| Remove matched alert from Sorted Set | Passed |
| Publish trigger to Redis Stream | Passed |
| Process a second price update at 220 | Passed |
| Prevent a second trigger for the same alert | Passed |
| Verify final trigger count equals 1 | Passed |

**Conclusion:** The isolated Matching Engine test successfully detected the matching alert and published exactly one trigger. A subsequent price update did not produce a duplicate trigger.

*Note: This test validates isolated Redis matching and trigger publishing. It does not yet verify PostgreSQL alert status updates, notification persistence, or end-to-end notification delivery. The test also uses a dedicated test stream and does not represent the final integrated production consumer.*

## T3: Duplicate Trigger Prevention

The Matching Engine uses atomic Redis operations to help prevent duplicate trigger publishing.

The isolated matching test uses a Lua script that removes an alert from its Sorted Set and publishes a trigger only if the removal succeeds.

Example:

```lua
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
```

This ensures that only the first successful removal of a matching alert can publish its trigger through this operation.

The notification/database layer should also use a conditional PostgreSQL update:

```sql
UPDATE alerts
SET status = 'triggered',
    triggered_at = NOW()
WHERE id = ?
  AND status = 'active';
```

A notification should only be created and sent if exactly one row was updated.

This provides an additional protection against duplicate notifications when the same trigger is processed more than once.

### T3 Test Results: Redis Lock Test

A separate test was performed to verify duplicate prevention using Redis `SET NX`.

The same Redis lock key was requested 10 times.

| Attempt | Result |
|---|---|
| 1 | TRIGGER ALLOWED |
| 2 | DUPLICATE BLOCKED |
| 3 | DUPLICATE BLOCKED |
| 4 | DUPLICATE BLOCKED |
| 5 | DUPLICATE BLOCKED |
| 6 | DUPLICATE BLOCKED |
| 7 | DUPLICATE BLOCKED |
| 8 | DUPLICATE BLOCKED |
| 9 | DUPLICATE BLOCKED |
| 10 | DUPLICATE BLOCKED |

**Result:** Only the first attempt successfully acquired the Redis lock. The remaining 9 attempts were blocked.

This confirms that Redis `SET NX` prevents repeated lock acquisition for the same alert while the lock exists.

*Note: The SET NX test validates Redis lock behavior only. The isolated Lua matching test separately validates atomic alert removal and trigger publishing. End-to-end notification idempotency still requires testing the PostgreSQL conditional update and notification consumer.*

## Price Simulator

The Node.js Price Simulator generates random-walk prices for 5,000 stock symbols and publishes updates to the Redis Stream `prices`.

### Features

- Generates 5,000 stock symbols (`STOCK0001` to `STOCK5000`).
- Initializes random prices between 50 and 500.
- Uses a random walk to simulate price movements.
- Publishes price updates to Redis Stream `prices`.
- Uses Redis pipelines to improve publishing throughput.
- Supports two throughput targets: 2,000 and 5,000 updates per second.

### Throughput Results

| Target throughput | Measured average |
|---|---:|
| 2,000 updates/sec | ~1,976 updates/sec |
| 5,000 updates/sec | ~4,903 updates/sec |

The simulator achieved approximately 98.8% of the 2,000 updates/sec target and 98.1% of the 5,000 updates/sec target.

*Note: Throughput values are local measurements and may vary depending on the machine and environment.*

## Remaining Validation and Testing

The following tests are still required to validate the complete system:

| Requirement | Status |
|---|---|
| Redis outage recovery using transactional outbox | Implemented and tested |
| Client retry with Idempotency-Key | Tested |
| Initial Hash vs Sorted Set benchmark with 100,000 alerts | Tested |
| Advanced Hash vs Sorted Set benchmark with 100,000 alerts and 20 price updates | Tested |
| Redis duplicate lock test (10 attempts) | Tested |
| Isolated Sorted Set load test with Redis Pipelining | Tested |
| Isolated Matching Engine alert detection and trigger publishing | Tested |
| Isolated duplicate trigger prevention using Lua and Sorted Set removal | Tested |
| PostgreSQL notification idempotency | Pending verification by C |
| Full Matching Engine sustained load with actual matching alerts at 2,000 updates/sec | Pending |
| Full Matching Engine sustained load with actual matching alerts at 5,000 updates/sec | Pending |
| End-to-end price-to-notification latency under 1 second | Pending |
| Full Docker Compose integration test | Pending |

## Technologies Used

- Laravel
- Node.js
- PostgreSQL
- Redis
- Redis Streams
- Redis Hashes
- Redis Sorted Sets
- Redis Pipelining
- Redis Lua Scripts
- Docker

## Project Goal

Build a scalable real-time stock price alert system capable of processing price updates for thousands of stock symbols and notifying users when their configured price targets are reached.

The target system is designed for:

- 5,000 stock symbols.
- 5 million users.
- Approximately one price update per second per stock.
- Notification delivery in less than one second after a price threshold is crossed.

## End-to-End Test

Run from a clean state:

```bash
docker compose down -v
docker compose up -d --build
```

Flow verified: `POST /api/alerts` → outbox worker → Redis → matching engine → `triggers` stream → notifier → `notifications` table.

| Check | Result |
|---|---|
| Alert created through the API | 201 |
| Price 105 published for a target of 100 | alert marked `triggered`, notification marked `sent` |
| Second price (106) for the same alert | no duplicate notification (`count = 1`) |
| Trigger → notification latency | ~92–99 ms |
| `user_id` carried through the whole flow | correct |

## T3: Replayed Trigger Events

The same trigger was replayed repeatedly for one alert. Notifications stored for that alert: 1.

## Notification Latency

Single end-to-end sample: 109 ms from price publish to notification (target: under 1 second). This was measured without load.
## Kafka bonus (B3)

The outbox rows are published to the Kafka topic `alerts.created` and a consumer writes them to Redis.
The Kafka bridge was tested with one alert end to end.

    docker compose -f docker-compose.yml -f docker-compose.kafka.yml up -d --scale outbox=0

## Kafka bonus: B1, B2, B4, B5

- B1: topic `prices` with 12 partitions (key = symbol), the matching engine runs as a consumer group.
- B2: the engine publishes to `alerts.triggered`, a notification service consumes it.
- B4: offsets are committed after the notification is stored, failures go to `alerts.dlq`, consumer lag is shown with `kafka-consumer-groups.sh`.
- B5: two engine instances run in one group. After one was killed, the other took over all 12 partitions and alerts were still triggered.

    bash kafka-up.sh
    bash kafka-demo.sh
