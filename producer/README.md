# Kafka Producer

The producer will read transactions from `data/transactions_sample.csv`.
It will convert each row into a JSON message and publish it to the Kafka
topic `card-transactions` at a configurable rate.