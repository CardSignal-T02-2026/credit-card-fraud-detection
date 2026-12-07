# Spark Structured Streaming

## Overview

CardSignal processes credit card transactions from Kafka using Spark Structured Streaming. The pipeline validates transactions, counts activity per card in five-minute event-time windows and stores results in MongoDB.

## Data flow

Kafka (`card-transactions`)
→ Parse and validate transactions
→ Individual transactions and blocked-card confirmation
→ Five-minute window aggregation
→ MongoDB

The application uses two independent streaming queries with separate checkpoints.

## T10 – Event-time window aggregation

The `WindowCounts.scala` object groups valid transactions by card ID and five-minute event-time windows.

### Configuration

| Setting | Value |
|---|---|
| Window size | 5 minutes |
| Watermark delay | 10 minutes |
| High-activity threshold | 3 transactions |
| Output mode | Update |
| Time zone | UTC |

Event time represents when a transaction occurred, rather than when Spark received it.

The ten-minute watermark allows delayed transactions to update older windows while limiting the amount of aggregation state retained by Spark. A longer watermark provides greater tolerance for late data but requires more memory and delays window finalization.

A card is provisionally flagged as having unusually high activity when at least three transactions occur within the same five-minute window. This threshold is above the maximum observed count in the small transaction sample and requires team agreement before final adoption.

High activity does not automatically mean that a card is blocked or that fraud has occurred.

### Late-event example

| Batch | Event time | Result |
|---|---|---|
| 1 | 12:01, 12:03 | First window count = 2 |
| 1 | 12:06 | Second window count = 1 |
| 2 | 12:02 | Late event accepted; first count = 3 |
| 3 | 12:30 | Watermark advances to 12:20 |
| 4 | 12:04 | Very late event rejected |

Update mode is used so that changed window counts are emitted immediately. Once the watermark has advanced sufficiently, expired windows are removed from Spark's internal state.

## T11 – MongoDB persistence

The `WriteResultsToMongo.scala` object writes streaming results to three MongoDB collections using foreachBatch.

Individual transactions use append output mode, while window counts use update output mode.

### Transactions

Stores valid individual transactions.

Example:

```json
{
  "_id": "test-1",
  "transaction_id": "test-1",
  "card_id": "0-0",
  "event_time": "2026-01-01T12:01:00Z",
  "confirmed_alert": true
}
```

### Alerts

Stores blocked-card alerts only when confirmed_alert is true.

Example:

```json
{
  "_id": "test-1:blocked_card",
  "transaction_id": "test-1",
  "card_id": "0-0",
  "alert_type": "blocked_card"
}
```

### Window counts

Stores the latest count for each card and five-minute window.

Example:

```json
{
  "_id": "0-0:1767268800:1767269100",
  "card_id": "0-0",
  "window_start": "2026-01-01T12:00:00Z",
  "window_end": "2026-01-01T12:05:00Z",
  "count": 3,
  "high_activity": true
}
```

Timestamp fields are stored as BSON dates in MongoDB.

### Idempotent writes

All collections use deterministic document IDs together with the following MongoDB connector options:

- idFieldList = _id
- operationType = replace
- upsertDocument = true

An upsert inserts a new document when its ID does not exist and replaces an existing document when the ID already exists.

Repeating the same output batch does not create duplicate documents. Republishing transactions to Kafka is different and may increase aggregation counts because input deduplication is not implemented.

### T09 integration

The confirmAlerts function provides a temporary integration point for the Bloom filter and exact blocklist implementation.

With the --demo-blocklist argument, card 0-0 is treated as blocked for demonstration purposes.

Without the argument, blocked-card alerts are disabled until T09 is integrated.

The final implementation must use exact blocklist confirmation rather than relying solely on Bloom filter matches.

## How to run

Run all commands from the repository root.

Requirements:

- Java 21
- sbt
- Kafka available at localhost:9092
- MongoDB available at localhost:27017

Use the team's existing Kafka and MongoDB startup configuration. No additional Scala dependencies are required.

Compile:

```bash
sbt compile
```

Check the MongoDB connection:

```bash
sbt "runMain MongoConnectionCheck"
```

Run the T10 console application:

```bash
sbt "runMain WindowCounts"
```

Alternatively, start the MongoDB streaming application in demo mode:

```bash
sbt "runMain WriteResultsToMongo --demo-blocklist"
```

In a separate terminal, replay the sample transactions:

```bash
sbt "runMain ReplayTransactions 5"
```

The argument 5 specifies five transactions per second.

## Testing

### T10 streaming test

```bash
sbt "runMain WindowCountsTest"
```

The test creates deterministic streaming micro-batches using temporary files. Kafka and MongoDB are not required.

Verified results:

- Correct counts in two five-minute windows.
- Accepted late transaction.
- High-activity detection.
- Watermark advancement.
- Rejection of one very late transaction.

Result: PASS – all T10 tests passed.

### T11 MongoDB test

```bash
sbt "runMain MongoWriteTest"
```

This test requires MongoDB but does not require Kafka. It creates an isolated test database and verifies the actual writer functions.

Verified document counts:

| Operation | Transactions | Alerts | Windows |
|---|---|---|---|
| First batch | 4 | 3 | 3 |
| Repeated first batch | 4 | 3 | 3 |
| Updated batch | 5 | 4 | 3 |
| Repeated updated batch | 5 | 4 | 3 |

The first window was successfully updated from count 2 to count 3 without creating another document.

Result: PASS – all T11 MongoDB tests passed.

Both deterministic tests passed on December 7, 2026.

The full Kafka-to-MongoDB streaming pipeline and actual T09 integration still require verification.

## How to change settings

In WindowCounts.scala:

- WindowSize changes the aggregation interval.
- WatermarkDelay changes the allowed event-time lateness.
- ActivityThreshold changes the high-activity rule.
- KafkaServer and KafkaTopic configure the input source.

In WriteResultsToMongo.scala:

- MongoUri configures the MongoDB connection.
- MongoDatabase selects the database.
- TransactionsCollection, AlertsCollection and WindowsCollection select the collection names.

Changing stateful aggregation settings may require fresh checkpoints.

## Checkpoints

Streaming progress is stored under the checkpoints directory.

Each streaming query has its own checkpoint to prevent conflicts and support recovery.

Stop the application before resetting checkpoints. Only delete checkpoints when intentionally resetting a disposable test run.

Removing checkpoints may cause previously consumed Kafka messages to be processed again.

## Troubleshooting

| Problem | Solution |
|---|---|
| Kafka connection refused | Check that the broker is running on port 9092. |
| MongoDB connection refused | Start the existing MongoDB server and run MongoConnectionCheck. |
| No alerts generated | Enable demonstration mode or integrate T09. |
| Checkpoint conflicts | Stop active queries and use separate checkpoint directories. |
| JVM add-opens errors | Run through sbt and retain the existing build.sbt Java options. |
| Java not recognized | Check JAVA_HOME and the Windows PATH. |
| Duplicate configuration key warnings | Verify the test assertions. These warnings did not prevent successful MongoDB writes in the tested environment. |
| Unexpectedly high counts | Check whether the same transactions were published to Kafka multiple times. |

## Development status

T10 and T11 implementations have passed their deterministic tests using the existing project dependencies.

Remaining integration work:

- Integrate the actual T09 blocklist confirmation.
- Verify the full Kafka-to-MongoDB streaming pipeline.
- Confirm the high-activity threshold with the team.