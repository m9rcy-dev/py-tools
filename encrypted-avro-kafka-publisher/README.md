# Encrypted Avro Kafka Publisher

This small project publishes a JSON payload to Kafka as encrypted Avro bytes.

Flow:

```text
JSON file -> Avro binary -> AES-256-GCM encrypted bytes -> Kafka value
```

Kafka headers include encryption metadata such as:

```text
encryption-key-id
effective-datetime
encryption-algorithm
content-type
schema-location
nonce
```

> Important: do **not** put the raw encryption key in Kafka headers. Use a safe key id, or in production use KMS/Vault/Secrets Manager and only send the key identifier or encrypted data key.

## Files

```text
publish_encrypted_avro.py  Main Kafka publisher
publish.sh                 Shell bootstrap script
requirements.txt           Python dependencies
customer.avsc              Sample Avro schema
customer.json              Sample JSON payload
README.md                  Usage guide
```

## Requirements

- Python 3.10+
- Access to Kafka
- Network access to install Python dependencies from PyPI

## Quick start

From this folder:

```sh
chmod +x publish.sh

export ENCRYPTION_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff

./publish.sh
```

By default, the script uses:

```text
BOOTSTRAP_SERVER=localhost:9092
TOPIC=customer-events
JSON_LOCATION=customer.json
AVRO_SCHEMA_LOCATION=customer.avsc
MESSAGE_KEY=customer-123
ENCRYPTION_KEY_ID=key-v1
EFFECTIVE_DATETIME=current timestamp
```

## Override values

```sh
export BOOTSTRAP_SERVER=my-kafka:9092
export TOPIC=my-topic
export JSON_LOCATION=/path/to/input.json
export AVRO_SCHEMA_LOCATION=/path/to/schema.avsc
export MESSAGE_KEY=my-message-key
export ENCRYPTION_KEY_ID=my-key-v1
export EFFECTIVE_DATETIME=2026-05-12T19:30:00+12:00
export ENCRYPTION_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff

./publish.sh
```

## Run Python directly

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

python publish_encrypted_avro.py \
  --bootstrap-server localhost:9092 \
  --topic customer-events \
  --json-location customer.json \
  --avro-schema-location customer.avsc \
  --message-key customer-123 \
  --encryption-key 00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff \
  --encryption-key-id key-v1 \
  --effective-datetime 2026-05-12T19:30:00+12:00
```

## Kafka value format

The Kafka message value is encrypted bytes, not plain Avro.

The consumer must:

1. Read the `nonce` header.
2. Use the correct key from `encryption-key-id`.
3. Decrypt the Kafka value using AES-256-GCM.
4. Deserialize the decrypted bytes using the Avro schema.

## Production notes

For production, avoid passing raw keys on the command line because they may appear in shell history or process lists.

Prefer:

- AWS KMS
- HashiCorp Vault
- Azure Key Vault
- Google Cloud KMS
- Kubernetes Secret mounted as a file
- CI/CD secret variables

Also consider using envelope encryption:

```text
Generate data key -> encrypt Avro payload -> encrypt data key with KMS -> put encrypted data key or key id in Kafka header
```

## SASL example

The Python script supports optional SASL arguments:

```sh
python publish_encrypted_avro.py \
  --bootstrap-server my-kafka:9093 \
  --topic customer-events \
  --json-location customer.json \
  --avro-schema-location customer.avsc \
  --message-key customer-123 \
  --encryption-key 00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff \
  --encryption-key-id key-v1 \
  --effective-datetime 2026-05-12T19:30:00+12:00 \
  --security-protocol SASL_SSL \
  --sasl-mechanism SCRAM-SHA-512 \
  --sasl-username my-user \
  --sasl-password my-password
```
