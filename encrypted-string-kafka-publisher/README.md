# Encrypted String Kafka Publisher

This tool encrypts a UTF-8 string with AES-256-GCM and publishes the encrypted
bytes to Kafka.

Flow:

```text
string input -> UTF-8 bytes -> AES-256-GCM encrypted bytes -> Kafka value
```

Kafka headers include encryption metadata such as:

```text
encryption-key-id
effective-datetime
encryption-algorithm
content-type
nonce
```

> Important: do **not** put the raw encryption key in Kafka headers. Use a safe
> key id, or in production use KMS/Vault/Secrets Manager and only send the key
> identifier or encrypted data key.

## Files

```text
publish_encrypted_string.py  Main Kafka publisher
publish.sh                   Shell bootstrap script
requirements.txt             Python dependencies
sample-message.txt           Example text payload
README.md                    Usage guide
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
export VALUE="hello encrypted kafka"

./publish.sh
```

To publish a longer value from a file:

```sh
export ENCRYPTION_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff
export VALUE_FILE=sample-message.txt

./publish.sh
```

By default, the script uses:

```text
BOOTSTRAP_SERVER=localhost:9092
TOPIC=encrypted-string-events
MESSAGE_KEY=message-1
ENCRYPTION_KEY_ID=key-v1
EFFECTIVE_DATETIME=current timestamp
```

## Override values

```sh
export BOOTSTRAP_SERVER=my-kafka:9092
export TOPIC=my-topic
export MESSAGE_KEY=my-message-key
export ENCRYPTION_KEY_ID=my-key-v1
export EFFECTIVE_DATETIME=2026-05-12T19:30:00+12:00
export ENCRYPTION_KEY=00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff
export VALUE_FILE=/path/to/long-message.txt

./publish.sh
```

## Run Python directly

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

python publish_encrypted_string.py \
  --bootstrap-server localhost:9092 \
  --topic encrypted-string-events \
  --message-key message-1 \
  --value-file sample-message.txt \
  --encryption-key 00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff \
  --encryption-key-id key-v1 \
  --effective-datetime 2026-05-12T19:30:00+12:00
```

## Kafka value format

The Kafka message value is encrypted bytes, not plain text.

The consumer must:

1. Read the `nonce` header.
2. Use the correct key from `encryption-key-id`.
3. Decrypt the Kafka value using AES-256-GCM.
4. Decode the decrypted bytes as UTF-8 text.

## Production notes

For production, avoid passing raw keys on the command line because they may
appear in shell history or process lists.

Prefer:

- AWS KMS
- HashiCorp Vault
- Azure Key Vault
- Google Cloud KMS
- Kubernetes Secret mounted as a file
- CI/CD secret variables

Also consider using envelope encryption:

```text
Generate data key -> encrypt string payload -> encrypt data key with KMS -> put encrypted data key or key id in Kafka header
```

## SASL example

The Python script supports optional SASL arguments:

```sh
python publish_encrypted_string.py \
  --bootstrap-server my-kafka:9093 \
  --topic encrypted-string-events \
  --message-key message-1 \
  --value "hello secure world" \
  --encryption-key 00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff \
  --encryption-key-id key-v1 \
  --effective-datetime 2026-05-12T19:30:00+12:00 \
  --security-protocol SASL_SSL \
  --sasl-mechanism SCRAM-SHA-512 \
  --sasl-username my-user \
  --sasl-password my-password
```
