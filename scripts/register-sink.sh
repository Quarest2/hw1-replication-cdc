#!/bin/bash

# Sink для orders_read
curl -i -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "sink-orders-read",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      "topics": "cdc.public.orders",
      "connection.url": "jdbc:postgresql://readdb:5432/readdb?user=postgres&password=postgres",
      "table.name.format": "orders_read",
      "insert.mode": "upsert",
      "pk.fields": "id",
      "pk.mode": "record_key",
      "delete.enabled": true,
      "auto.create": false,
      "auto.evolve": false,
      "transforms": "unwrap",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState"
    }
  }'

# Sink для orders_read_2 (только подмножество колонок)
# Используем SMT для выборки полей
curl -i -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "sink-orders-read-2",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      "topics": "cdc.public.orders",
      "connection.url": "jdbc:postgresql://readdb:5432/readdb?user=postgres&password=postgres",
      "table.name.format": "orders_read_2",
      "insert.mode": "upsert",
      "pk.fields": "id",
      "pk.mode": "record_key",
      "delete.enabled": true,
      "auto.create": false,
      "auto.evolve": false,
      "transforms": "unwrap,filter",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.filter.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
      "transforms.filter.include": "id,customer,status"
    }
  }'