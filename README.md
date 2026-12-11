# CardSignal

CardSignal monitors a stream of credit card transactions for activity on blocked cards and bursts of transactions on the same card. A Scala producer replays historical transactions through Apache Kafka. Spark Structured Streaming checks each card, counts activity in five-minute windows, and writes its results to MongoDB. Spark SQL turns the stored transactions into CSV tables for the dashboard.

In the team's **100,000-transaction replay**, two cards on the project blocklist generated **59 confirmed alerts**. The project uses a test blocklist to demonstrate detection. An alert identifies a transaction involving a listed card. The data sent through Kafka contains no bank approval or decline decision.

[Replay results](#verified-replay) · [Project structure](#project-structure) · [Run locally](#run-locally) · [Tests](#tests) · [Analytics exports](#analytics-exports)

## How the pipeline works

```mermaid
flowchart TD
    B["Source CSV in Backblaze B2"] --> E["Export a random sample"]
    E --> F["JSON Lines file in event-time order"]
    F --> K["ReplayTransactions publishes to Kafka"]
    K --> V["Spark parses and validates each event"]
    V --> C["Bloom filter and exact blocklist check"]
    V --> W["Five-minute counts per card"]
    C --> T["MongoDB transactions"]
    C -->|Confirmed match| A["MongoDB alerts"]
    W --> G["MongoDB window_counts"]
    T --> Q["Spark SQL analytics"]
    Q --> R["Seven dashboard CSVs"]
```

**Input.** The cloud reader opens `credit_card_transactions-ibm_v2.csv` in Backblaze B2. The exporter samples rows using a seed, builds a card ID from `User-Card`, and sorts the sample by event time. The producer sends one JSON line per Kafka message. The repository includes the sample used for the verified run. [Source dataset on Kaggle](https://www.kaggle.com/datasets/ealtman2019/credit-card-transactions) · [Included 100,000-event sample](data/transactions_random_100k.jsonl)

```json
{"transaction_id":"b2-random-42-100000-96199","card_id":"791-1","event_time":"1991-02-24T13:10:00"}
```

**Validation and card checks.** Spark accepts parseable events with nonblank transaction and card IDs and a readable timestamp. For each valid event, the Bloom filter first tests the card ID. A negative result skips the exact lookup. A possible match triggers an exact lookup against the packaged test blocklist. Only a confirmed match produces an alert.

**Window counts.** A second query groups valid transactions by card and five-minute UTC event-time window. Three or more transactions on the same card in one window set `high_activity=true`. A ten-minute watermark delay allows late arrivals to update windows whose state Spark still holds. This activity flag and a blocked-card alert answer different questions about the same event stream.

| MongoDB collection | One document represents | Example fields |
| --- | --- | --- |
| `transactions` | One valid transaction, keyed by transaction ID | `card_id`, `event_time`, `bloom_match`, `exact_check`, `confirmed_alert` |
| `alerts` | One confirmed transaction alert, keyed by transaction ID and alert type | `transaction_id`, `card_id`, `alert_type` |
| `window_counts` | One card in one five-minute window | `window_start`, `window_end`, `count`, `high_activity` |

## Verified replay

| Measurement | Observed result |
| --- | ---: |
| Messages acknowledged by Kafka | 100,000 |
| Messages read back from partition 0 | 100,000 |
| Messages that failed format validation | 0 |
| Transactions stored in Atlas and analyzed by Spark SQL | 100,000 |
| Confirmed blocked-card alerts | **59** |
| Distinct blocked cards seen in transactions | **2** |
| Stored card-and-window combinations | 99,992 |

Card `0-0` appeared in 21 alerted transactions and `2-0` appeared in 38. The third reference card, `1-0`, did not appear in this sample. All 59 alerted transactions are included in the 100,000 valid transactions. The verified Kafka interval was partition 0, offsets **10,102 inclusive to 110,102 exclusive**. [Replay verification](producer/README.md) · [Analytics results guide](analytics/results/README.md)

## Project structure

| Location | Responsibility |
| --- | --- |
| [data/](data/) | Cloud CSV reader, replay samples, reference card IDs, and an example alert. |
| [src/main/scala/Main.scala](src/main/scala/Main.scala) | Opens the cloud dataset, prints its schema, and previews rows. |
| [producer/](producer/README.md) | Exports a sample, publishes it to Kafka, and verifies a specified replay interval. |
| [spark/](spark/README.md) | Reads Kafka, validates events, checks cards, computes windows, writes to MongoDB, and provides integration checks. |
| [analytics/](analytics/README.md) | Reads stored transactions using Spark SQL and exports dashboard CSVs to `analytics/results/`. |
| [build.sbt](build.sbt) and [project/build.properties](project/build.properties) | Define the Scala source folders, dependencies, JVM options, and sbt version. |

Two companion repositories serve different parts of CardSignal.

| Repository | Role |
| --- | --- |
| [cardsignal-bloom-filter](https://github.com/CardSignal-T02-2026/cardsignal-bloom-filter) | Supplies `BlockedCardChecker`, its packaged blocklist, and a benchmark for the checker. Spark uses this library when evaluating cards. |
| [cardsignal-dashboard](https://github.com/CardSignal-T02-2026/cardsignal-dashboard) | Tracks the visualization component for alerts and card activity. The analytics code and CSV export commands are in this repository. |

## Run locally

The project uses **JDK 21**, **Scala 2.13.18**, **sbt 1.13.0**, **Spark 4.2.0**, Kafka on `localhost:9092`, and the MongoDB Spark Connector **11.1.0**. The commands below use the **IntelliJ sbt shell** unless a block is labeled PowerShell.

### 1. Connect the Bloom library

To get both projects on a new machine, run these commands in PowerShell.

```powershell
git clone https://github.com/CardSignal-T02-2026/credit-card-fraud-detection.git
git clone https://github.com/CardSignal-T02-2026/cardsignal-bloom-filter.git
```

Open the Bloom repository in IntelliJ and run `publishLocal` in **its** sbt shell. This installs the checker and its blocklist in the local sbt repository. The main project's `build.sbt` already declares `cardsignal-bloom-filter` version `0.1.0-SNAPSHOT`. Then open **this repository** and run the following commands in its sbt shell.

```text
compile
runMain spark.BloomIntegrationTest
```

A successful check prints `PASS: Spark verified all 3 cards using the packaged blocklist`. If you change the checker or blocklist, publish it again before testing the streaming project. [Bloom setup and decision examples](spark/README.md#connect-the-bloom-library)

### 2. Configure data access

Create a local `data/.env` using your own connection details. The Atlas run used the database `cardsignal_test`.

```dotenv
MONGODB_URI=<your-mongodb-connection-string>
MONGODB_DATABASE=cardsignal_test
```

The analytics reader gets both settings from this file. Before starting the writer, check the destination in `spark/WriteResultsToMongo.scala`. The team's Atlas version also reads these settings from `data/.env`. A checkout with `MongoUri` set to `mongodb://localhost:27017` writes to local MongoDB. Use the same destination for the writer and the analytics reader.

**Optional cloud export.** Replaying the included JSONL file requires only the file and Kafka. To preview the original CSV or export a fresh sample from B2, also set `B2_KEY_ID` and `B2_APP_KEY` in `data/.env`. The following example writes a separate file using seed 42.

```text
runMain Main
runMain producer.ExportTransactionSample 100000 transactions_fresh_100k.jsonl 42
```

### 3. Run a new Kafka replay

Start the team's local Kafka broker. For an initialized Windows installation under `C:\kafka`, use **PowerShell** to create the topic if needed and record its end offset before publishing.

```powershell
C:\kafka\bin\windows\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic card-transactions --partitions 1 --replication-factor 1
C:\kafka\bin\windows\kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic card-transactions --time latest
```

1. **Choose the starting point.** On a fresh, empty topic, partition 0 starts at offset 0. On an existing topic, use the end offset you just recorded to isolate the new replay. Check `startingOffsets` in `spark/WindowCounts.scala`. Spark resumes saved progress when a checkpoint exists. Use separate checkpoint directories and an empty test database for an independent run.
2. **Start the writer.** In the project's sbt shell run `runMain spark.WriteResultsToMongo`. The transaction and window queries keep running as new events arrive.
3. **Publish once.** From a second sbt session, run `runMain producer.ReplayTransactions 500 transactions_random_100k.jsonl`. In an IntelliJ Application run configuration, use `producer.ReplayTransactions` as the main class and `500 transactions_random_100k.jsonl` as its program arguments. The first argument is the target events per second. Completion prints `Kafka acknowledged 100000 messages`.
4. **Verify the interval.** Repeat the PowerShell offset command. Set the start, end, and expected count in `producer/VerifyReplay.scala` to your recorded values, then run `runMain producer.VerifyReplay`. For the included sample, expect 100,000 accepted and 0 rejected by format validation.

The writer uses stable document IDs and upserts, so retrying an output batch replaces the corresponding documents. Publishing the input file again creates new Kafka messages and can increase window counts. To analyze an existing Atlas run, go directly to the export below.

## Analytics exports

After the writer catches up, or whenever you want to analyze already-stored transactions, run the analytics reader from the sbt shell.

```text
runMain analytics.ReadAtlasTransactions
```

The completed full-sample run printed `Stored transactions analyzed: 100000`. The program writes the following seven CSVs under `analytics/results/`. Optional `ANALYTICS_START_DATE` and `ANALYTICS_END_DATE` settings select an inclusive UTC date range in `YYYY-MM-DD` format. [CSV columns and usage](analytics/results/README.md)

| Analysis | Generated files |
| --- | --- |
| Overall transaction, alert, and distinct-card totals | `dashboard_summary.csv` |
| Transactions and alerts over time | `daily_activity.csv`, `monthly_activity.csv` |
| Separate daily transaction and alert series | `daily_transactions.csv`, `daily_blocked_alerts.csv` |
| Ten most active cards and individual confirmed alerts | `top_cards.csv`, `confirmed_alerts.csv` |

## Tests

| IntelliJ sbt shell command | What it verifies |
| --- | --- |
| `runMain spark.BloomIntegrationTest` | Confirms a listed card, skips a definite negative, and clears a Bloom false positive using the exact lookup. |
| `runMain spark.WindowCountsTest` | Checks five-minute counts, high activity, an accepted late event, and an event dropped after a window expires. Uses a local file stream. |
| `runMain spark.MongoConnectionCheck` | Writes and reads back a sample row against local MongoDB at `localhost:27017`. |
| `runMain spark.MongoWriteTest` | Checks transactions, alerts, window updates, and repeated writes in a separate timestamped test database on the configured MongoDB server. |

To inspect live Kafka input, run `runMain spark.ReadKafkaTransactions`. To inspect window updates in the console, run `runMain spark.WindowCounts`. [Streaming programs and expected test outputs](spark/README.md)

## Team

Sana Saleh · Nedal Shoqo · Tariq Abu Alsoud

