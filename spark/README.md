# CardSignal Spark Streaming

The `spark/` directory contains the Scala programs that read transactions from Kafka, validate their fields, check cards against the project blocklist, and write results to MongoDB. It also includes four checks that exercise these operations with small, reproducible inputs.

## Streaming programs

| Program | What it does |
| --- | --- |
| [ReadKafkaTransactions.scala](ReadKafkaTransactions.scala) | Reads `card-transactions` from the earliest available Kafka offset and displays each message's validation status in the console preview. Invalid rows carry the reason for failure. |
| [WindowCounts.scala](WindowCounts.scala) | Validates incoming transactions and groups them by card and five-minute UTC window. Running the object directly prints updated window counts. |
| [WriteResultsToMongo.scala](WriteResultsToMongo.scala) | Uses the validator from `WindowCounts` and starts two streaming queries. One writes transactions and confirmed alerts. The other writes updated window counts. |

A valid message contains a nonblank `transaction_id`, a nonblank `card_id`, and a readable `event_time`. A transaction can pass this format check and still trigger a blocked-card alert.

## Connect the Bloom library

The card checker lives in the team's [cardsignal-bloom-filter repository](https://github.com/CardSignal-T02-2026/cardsignal-bloom-filter). Use JDK 21 and the **IntelliJ sbt shell** for each project.

1. Open `cardsignal-bloom-filter` and run `publishLocal` in its sbt shell. This publishes a JAR on your machine containing `BlockedCardChecker` and the reference blocklist.
2. Open `credit-card-fraud-detection`. Its [build.sbt](../build.sbt) already declares the dependency shown below. Run `compile` in this project's sbt shell.

   ```scala
   libraryDependencies += "cardsignal-bloom-filter" %% "cardsignal-bloom-filter" % "0.1.0-SNAPSHOT"
   ```

3. Prepare `data/.env` as described in the [project setup](../README.md#2-configure-data-access), then run `runMain spark.BloomIntegrationTest` in the same shell. The test calls the writer's `confirmAlerts` function. On success it prints `PASS: Spark verified all 3 cards using the packaged blocklist`.

During normal operation, `confirmAlerts` loads `/cardsignal/bloom/blocked_cards_reference.json` from the JAR and calls the checker for each card ID. The integration test covers all three outcomes.

| Test card | `bloom_match` | `exact_check` | `confirmed_alert` |
| --- | --- | --- | --- |
| `0-1` | `false` | `SKIPPED` | `false` |
| `56-0` | `true` | `UNLISTED` | `false` |
| `0-0` | `true` | `BLOCKED` | `true` |

A Bloom match triggers an exact lookup. The `56-0` case shows why this matters. The filter returns a possible match, but the card is absent from the reference list, so Spark records no alert.

## What MongoDB stores

| Collection | One document per | Stored result |
| --- | --- | --- |
| `transactions` | Valid transaction ID | Card ID, event time, and the three blocklist decision fields shown above. |
| `alerts` | Transaction with a confirmed blocklist match | Transaction ID, card ID, and the alert type `blocked_card`. |
| `window_counts` | Card ID and five-minute window | UTC window boundaries, transaction count, and `high_activity`. |

The aggregation keeps a set of distinct `transaction_id` values for each card and five-minute event-time window. A repeated ID in that group counts once, including copies in later batches. Different IDs at the same timestamp count separately. The third distinct ID sets `high_activity` to `true`. Casting the set size to `long` preserves the existing MongoDB count type.

The ten-minute watermark delay lets late events update open windows. Spark retains IDs for each open group, so memory usage grows with the number of distinct transactions in active windows. The replay assumes a transaction keeps the same card and event time. An ID assigned to another card or another window belongs to a separate group.

### Window checkpoints

The aggregation now stores sets of IDs. Its state is incompatible with checkpoints that stored only counters. The console uses `checkpoints/window-counts-v2`. The MongoDB window query uses `checkpoints/window-persistence-v2` plus the existing run suffix. The transaction and alert query keeps its existing checkpoint path.

Keep old checkpoints intact. A new window checkpoint reads from the earliest retained Kafka offset. Before running against a database with historical results, verify that the source contains exactly the intended replay. A partial history can overwrite complete totals. For an isolated run, use a clean checkout, an empty test database and a separate local Kafka environment. To test the change without either service, run `runMain spark.WindowCountsTest`.

## Run the streams

Start Kafka at `localhost:9092` with the topic `card-transactions` available. From the main project's **sbt shell**, choose the program for the output you need.

| Command | Output |
| --- | --- |
| `runMain spark.ReadKafkaTransactions` | Console preview of transaction IDs, card IDs, event times, and validation status. A new run can show older samples first. |
| `runMain spark.WindowCounts` | Console preview of updated counts per card and window. |
| `runMain spark.WriteResultsToMongo` | Writes all three MongoDB collections. For the Atlas replay, the team configured `MONGODB_URI` and `MONGODB_DATABASE` in `data/.env` and used the database `cardsignal_test`. |

On a first run, `WindowCounts` and `WriteResultsToMongo` read from the earliest retained Kafka offset. On restart, each query resumes from its own checkpoint. The recorded replay began at offset 10,102 on the team's broker. A fresh topic can start at zero without any code changes. See the [replay commands](../README.md#3-run-a-new-kafka-replay) for the quick check and full sample.

## Run the checks

Each check creates its own input, so Kafka can be stopped. Run the command in the main project's **sbt shell**.

| Check | Command | What to look for |
| --- | --- | --- |
| [BloomIntegrationTest.scala](BloomIntegrationTest.scala) | `runMain spark.BloomIntegrationTest` | The packaged checker returns the three decisions shown above. |
| [MongoConnectionCheck.scala](MongoConnectionCheck.scala) | `runMain spark.MongoConnectionCheck` | Local MongoDB at `localhost:27017` returns the sample row `sample-v1-row-1` with amount `134.09` and `fraud_label=false`. |
| [MongoWriteTest.scala](MongoWriteTest.scala) | `runMain spark.MongoWriteTest` | Uses a timestamped test database on the configured MongoDB server. Repeating the initial batch preserves 4 transactions, 3 alerts, and 3 windows. Adding the late transaction changes the totals to 5, 4, and 3. |
| [WindowCountsTest.scala](WindowCountsTest.scala) | `runMain spark.WindowCountsTest` | Reads temporary files as a stream. Replaying an earlier ID leaves the count at 2 and `high_activity` false. Two copies of a new late ID raise the count to 3 and set `high_activity` true. An event for the expired window is dropped. |

## Results from the 100,000-transaction replay

All **100,000 transactions** passed format validation and were stored in Atlas. Spark wrote **59 confirmed alerts across 2 distinct blocked cards** and **99,992 card-and-window documents**. Card `0-0` appeared in 21 alerted transactions and `2-0` in 38. The third card on the project's test blocklist, `1-0`, did not appear in this sample. The 59 alerted transactions are included in the 100,000 valid transactions.
