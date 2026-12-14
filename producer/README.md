# CardSignal Kafka Producer

This module publishes sampled credit card transactions to the Kafka topic `card-transactions` in file order. The repository includes the [100,000-transaction sample](../data/transactions_random_100k.jsonl) used for the verified replay, sorted by event time. Each line in the file is one JSON event and becomes one Kafka message.

| Program | Role |
| --- | --- |
| [ExportTransactionSample.scala](ExportTransactionSample.scala) | Reads the source CSV from Backblaze B2, selects a random sample, and writes it as JSON Lines (JSONL). |
| [ReplayTransactions.scala](ReplayTransactions.scala) | Reads a JSONL file from `data/`, publishes each line, and reports how many messages Kafka acknowledged. |
| [VerifyReplay.scala](VerifyReplay.scala) | Reads a specified range of offsets from partition 0 and checks the messages using the same transaction validator as the MongoDB writer. |

## Replay the included sample

Start Kafka on `localhost:9092` with the topic `card-transactions` available. Open the project from the repository root. Use **PowerShell** for the Kafka command and the **sbt shell** for the Scala commands.

For a quick check on an empty topic, run `runMain producer.ReplayTransactions`. It sends the 20 records in [transactions_smoke.jsonl](../data/transactions_smoke.jsonl) at a target of 5 events per second. Once Kafka acknowledges all 20 messages, run `runMain producer.VerifyReplay 0 20 20`. Use a separate run for the full sample because it includes those same 20 records.

For the full replay, follow these steps.

1. Record the topic's end offset before publishing. On Windows with Kafka installed under `C:\kafka`, run this in PowerShell.

   ```powershell
   C:\kafka\bin\windows\kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic card-transactions --time latest
   ```

2. Publish the sample from the sbt shell.

   ```text
   runMain producer.ReplayTransactions 500 transactions_random_100k.jsonl
   ```

   The first argument is the target rate in events per second. The second is the filename under `data/`. The producer waits for each acknowledgement and prints the measured rate at the end. Running this command again appends another copy of the events to Kafka.

3. Once the producer prints `Kafka acknowledged 100000 messages`, repeat the PowerShell command. Pass the two recorded offsets for partition 0 and the expected message count to the verifier. For a fresh topic whose end offset advanced from 0 to 100,000, run the following command.

   ```text
   runMain producer.VerifyReplay 0 100000 100000
   ```

   The verifier includes the start offset and stops just before the end offset. It counts how many messages pass or fail the record-format check and saves the summary to `replay-validation-<start>-<end>.txt` in the repository root.

### Verify an existing replay

If Kafka still retains the team's original records on the same topic and partition, verify that interval directly from the sbt shell.

```text
runMain producer.VerifyReplay 10102 110102 100000
```

This command reads the historical interval and writes a local text summary. It leaves Kafka and MongoDB unchanged. For a different run, use its own start offset, exclusive end offset, and expected message count.

## Verified replay

| Metric | Result | Source |
| --- | ---: | --- |
| **Distinct blocked cards in the replay** | **2** | `dashboard_summary.csv` · `distinct_alerted_cards` |
| **Confirmed blocked-card alerts** | **59** | `dashboard_summary.csv` · `confirmed_blocked_card_alerts` |
| Messages acknowledged by Kafka | 100,000 | `ReplayTransactions` |
| Messages read from Kafka | 100,000 | `VerifyReplay` |
| Messages that passed the format check | 100,000 | `VerifyReplay` |
| Messages that failed the format check | 0 | `VerifyReplay` |

The verifier read partition 0 from offset 10,102 (inclusive) to 110,102 (exclusive). Each message had valid JSON, nonblank transaction and card IDs, and a readable event timestamp.

### Why 2 cards produced 59 alerts

The project's test blocklist contains three card IDs. Two appeared in the replay. Spark recorded one alert for each transaction involving either card.

| Card ID on the test blocklist | Transactions in the replay | Confirmed alerts |
| --- | ---: | ---: |
| `0-0` | 21 | 21 |
| `2-0` | 38 | 38 |
| `1-0` | 0 | 0 |

All **59 alerted transactions** are included in the 100,000 valid messages. Here, **blocked** means that the card ID matched the project's test blocklist. Whether a bank approved or declined a payment is unknown from these records.

### Reading the Bloom filter result in Atlas

Spark runs the Bloom filter on each validated card ID. The `exact_check` field describes the subsequent lookup in the blocklist.

| `bloom_match` | `exact_check` | `confirmed_alert` | Interpretation |
| --- | --- | --- | --- |
| `false` | `SKIPPED` | `false` | The Bloom filter ruled out a match, so Spark skipped the exact lookup. Card `791-1` in this replay is an example. |
| `true` | `UNLISTED` | `false` | The Bloom filter returned a possible match. The exact lookup cleared the card. |
| `true` | `BLOCKED` | `true` | The exact lookup found the card on the test blocklist. Spark recorded an alert for this transaction. |

## Generate a sample from Backblaze B2

To generate a fresh sample, set `B2_KEY_ID` and `B2_APP_KEY` in your local `data/.env`. The exporter uses [CloudDataReader.scala](../data/CloudDataReader.scala) to read `credit_card_transactions-ibm_v2.csv` from the `credit-card-fraud-detection` bucket. In the sbt shell, pass the sample size, output filename, and random seed in that order.

```text
runMain producer.ExportTransactionSample 100000 transactions_random_100k.jsonl 42
```

The exporter writes the file under `data/`, replacing any file with the same name. It combines `User` and `Card` into `card_id`, builds `event_time` from the source date and time, and sorts the output by `event_time` and then `transaction_id`.

First event in the included sample

```json
{"transaction_id":"b2-random-42-100000-96199","card_id":"791-1","event_time":"1991-02-24T13:10:00"}
```
