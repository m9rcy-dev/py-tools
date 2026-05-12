# Python Development Tools

This repository contains small Python tools used for development and testing,
with a focus on publishing encrypted messages to Kafka.

## Tools

### `encrypted-avro-kafka-publisher`

Publishes a JSON payload to Kafka as Avro bytes encrypted with AES-256-GCM.

Use it when you need:

- Avro serialization before encryption
- schema-driven test messages
- encrypted Kafka payloads with metadata headers

Start here:

- [Tool README](./encrypted-avro-kafka-publisher/README.md)
- Main script: [encrypted-avro-kafka-publisher/publish_encrypted_avro.py](./encrypted-avro-kafka-publisher/publish_encrypted_avro.py)

Quick example:

```sh
cd encrypted-avro-kafka-publisher
export ENCRYPTION_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff
./publish.sh
```

### `encrypted-string-kafka-publisher`

Publishes a plain UTF-8 string to Kafka after encrypting it with AES-256-GCM.

Use it when you need:

- encrypted string payloads instead of Avro
- support for long text values
- the option to publish inline text or text from a file

Start here:

- [Tool README](./encrypted-string-kafka-publisher/README.md)
- Main script: [encrypted-string-kafka-publisher/publish_encrypted_string.py](./encrypted-string-kafka-publisher/publish_encrypted_string.py)

Quick example:

```sh
cd encrypted-string-kafka-publisher
export ENCRYPTION_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff
export VALUE_FILE=sample-message.txt
./publish.sh
```

## Local Kafka For Testing

The repo includes a root-level Docker Compose file and `Makefile` targets to
spin up a single local Kafka broker for testing.

Requirements:

- Docker Desktop or compatible Docker engine
- Docker Compose v2

Commands:

```sh
make kafka-up
make kafka-ps
make kafka-logs
make kafka-down
```

Kafka will be available on:

```text
localhost:9092
```

Topics are auto-created by the broker when your publisher sends the first
message.

## Typical Workflow

1. Start Kafka from the repository root:

```sh
make kafka-up
```

2. In a tool directory, create a virtual environment and run the publisher via
   its `publish.sh` wrapper.

3. Use `BOOTSTRAP_SERVER=localhost:9092` unless you intentionally target a
   different Kafka cluster.

## Security Notes

- These tools are intended for local development and testing.
- Do not commit real encryption keys.
- Do not put raw encryption keys into Kafka headers.
- For production, use a proper secret manager or KMS-backed envelope
  encryption flow.

## Repository Hygiene

The repository includes a `.gitignore` to avoid committing common local files
such as Python virtual environments, caches, IDE metadata, and macOS Finder
artifacts.
