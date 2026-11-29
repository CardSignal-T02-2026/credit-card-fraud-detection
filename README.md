# CardSignal — Real-Time Credit Card Fraud Detection

Big Data Engineering | Fall 2026 | Team T02

## Project Overview

CardSignal will monitor a stream of synthetic credit card transactions.
Kafka will deliver the transactions to Spark, which will count transactions
per card in five-minute windows. A Bloom filter will flag possible matches
with a list of blocked cards. The system will verify each match against
the exact list before issuing an alert.

MongoDB will store the transactions, confirmed alerts, and window counts.
The team will use Spark SQL and a dashboard to explore the results.

## Team Responsibilities

| Team member | Main responsibilities |
| --- | --- |
| Sana Saleh | Bloom filter, blocked-card verification, performance evaluation, and MongoDB integration |
| Nedal Shoqo | Dataset preparation, Kafka producer, and Spark SQL queries |
| Tariq Abu Alsuod | Spark Structured Streaming, windowing, watermarking, and dashboard |

## First Milestone

For the December 6–10 progress check, we will send a transaction to Kafka
and show the same transaction ID in Spark.

## Project Repositories

| Repository | Purpose |
| --- | --- |
| [Transaction Processing](https://github.com/CardSignal-T02-2026/credit-card-fraud-detection) | Streams transactions through Kafka and Spark and stores the results in MongoDB. |
| [Bloom Filter](https://github.com/CardSignal-T02-2026/cardsignal-bloom-filter) | Checks cards against the blocklist, verifies matches, and measures filter performance. |
| [Dashboard](https://github.com/CardSignal-T02-2026/cardsignal-dashboard) | Displays confirmed alerts and five-minute transaction counts per card. |
