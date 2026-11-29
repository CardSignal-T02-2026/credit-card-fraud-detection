# Spark Structured Streaming

The streaming job will read transactions from the Kafka topic `card-transactions`.
It will count transactions per card in five-minute windows and use a watermark
to handle late events.

A Bloom filter will flag cards that may be on the blocklist. The job will verify
each match against the exact blocklist before issuing an alert. It will write
transactions, confirmed alerts, and window counts to MongoDB.