#!/usr/bin/env python3
"""
Publish a JSON payload to Kafka as Avro bytes encrypted with AES-256-GCM.

Flow:
  JSON file -> Avro binary -> AES-GCM encrypted bytes -> Kafka value

Kafka headers include encryption metadata such as key id, effective datetime,
algorithm, schema location/name, and nonce. Do NOT put the raw encryption key
in Kafka headers.
"""

import argparse
import json
import os
import sys
from io import BytesIO
from pathlib import Path
from typing import Any, Dict, Tuple

from confluent_kafka import Producer
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastavro import parse_schema, schemaless_writer


def load_json_file(path: str) -> Dict[str, Any]:
    file_path = Path(path)
    if not file_path.exists():
        raise FileNotFoundError(f"JSON file not found: {path}")

    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)


def load_avro_schema(path: str) -> Dict[str, Any]:
    file_path = Path(path)
    if not file_path.exists():
        raise FileNotFoundError(f"Avro schema file not found: {path}")

    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)


def json_to_avro_bytes(payload: Dict[str, Any], avro_schema: Dict[str, Any]) -> bytes:
    buffer = BytesIO()
    parsed_schema = parse_schema(avro_schema)
    schemaless_writer(buffer, parsed_schema, payload)
    return buffer.getvalue()


def encryption_key_from_hex(hex_key: str) -> bytes:
    try:
        key = bytes.fromhex(hex_key)
    except ValueError as exc:
        raise ValueError("Encryption key must be valid hex") from exc

    if len(key) != 32:
        raise ValueError(
            "Encryption key must be 32 bytes / 64 hex characters for AES-256-GCM"
        )

    return key


def encrypt_bytes(data: bytes, encryption_key: bytes) -> Tuple[bytes, bytes]:
    # AES-GCM standard nonce length is 12 bytes.
    nonce = os.urandom(12)
    aesgcm = AESGCM(encryption_key)

    # The returned encrypted value contains ciphertext + authentication tag.
    encrypted = aesgcm.encrypt(nonce, data, None)
    return nonce, encrypted


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"Delivery failed: {err}", file=sys.stderr)
    else:
        print(
            f"Message delivered to {msg.topic()} [{msg.partition()}] offset {msg.offset()}"
        )


def build_headers(args: argparse.Namespace, nonce: bytes) -> list[tuple[str, bytes]]:
    return [
        ("encryption-key-id", args.encryption_key_id.encode("utf-8")),
        ("effective-datetime", args.effective_datetime.encode("utf-8")),
        ("encryption-algorithm", b"AES-256-GCM"),
        ("content-type", b"application/avro+encrypted"),
        ("schema-location", args.avro_schema_location.encode("utf-8")),
        ("nonce", nonce),
    ]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish JSON as encrypted Avro bytes to Kafka."
    )
    parser.add_argument("--bootstrap-server", required=True, help="Kafka bootstrap server")
    parser.add_argument("--topic", required=True, help="Kafka topic name")
    parser.add_argument("--json-location", required=True, help="Path to input JSON file")
    parser.add_argument("--avro-schema-location", required=True, help="Path to Avro schema .avsc file")
    parser.add_argument("--message-key", required=True, help="Kafka message key")
    parser.add_argument(
        "--encryption-key",
        required=True,
        help="AES-256 key as 64 hex characters. For local testing only; prefer KMS/Vault/Secrets Manager in production.",
    )
    parser.add_argument(
        "--encryption-key-id",
        required=True,
        help="Safe key identifier to place in Kafka headers. Do not use the raw key here.",
    )
    parser.add_argument(
        "--effective-datetime",
        required=True,
        help="Effective datetime to place in Kafka headers, e.g. 2026-05-12T19:30:00+12:00",
    )
    parser.add_argument(
        "--security-protocol",
        default=None,
        help="Optional Kafka security protocol, e.g. SASL_SSL or SSL",
    )
    parser.add_argument(
        "--sasl-mechanism",
        default=None,
        help="Optional SASL mechanism, e.g. PLAIN or SCRAM-SHA-512",
    )
    parser.add_argument("--sasl-username", default=None, help="Optional SASL username")
    parser.add_argument("--sasl-password", default=None, help="Optional SASL password")
    return parser.parse_args()


def build_producer_config(args: argparse.Namespace) -> dict[str, str]:
    config = {"bootstrap.servers": args.bootstrap_server}

    if args.security_protocol:
        config["security.protocol"] = args.security_protocol
    if args.sasl_mechanism:
        config["sasl.mechanism"] = args.sasl_mechanism
    if args.sasl_username:
        config["sasl.username"] = args.sasl_username
    if args.sasl_password:
        config["sasl.password"] = args.sasl_password

    return config


def main() -> None:
    args = parse_args()

    payload = load_json_file(args.json_location)
    avro_schema = load_avro_schema(args.avro_schema_location)
    avro_bytes = json_to_avro_bytes(payload, avro_schema)

    encryption_key = encryption_key_from_hex(args.encryption_key)
    nonce, encrypted_payload = encrypt_bytes(avro_bytes, encryption_key)

    producer = Producer(build_producer_config(args))

    producer.produce(
        topic=args.topic,
        key=args.message_key.encode("utf-8"),
        value=encrypted_payload,
        headers=build_headers(args, nonce),
        callback=delivery_report,
    )

    producer.flush()


if __name__ == "__main__":
    main()
