# PGMQ Relay

[![CI](https://github.com/lightsaway/pgmq-relay/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lightsaway/pgmq-relay/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/lightsaway/pgmq-relay?display_name=tag&sort=semver)](https://github.com/lightsaway/pgmq-relay/releases/latest)

PGMQ Relay moves messages from PostgreSQL queues managed by [PGMQ](https://github.com/pgmq/pgmq) to Kafka, RabbitMQ, or NATS.

Use it as a transactional outbox by writing a business change and a PGMQ message in the same PostgreSQL transaction. Once that transaction commits, the relay publishes the message to the configured broker.

[Documentation](https://lightsaway.github.io/pgmq-relay/) · [Install](https://lightsaway.github.io/pgmq-relay/install.html) · [Releases](https://github.com/lightsaway/pgmq-relay/releases/latest)

## Architecture

```mermaid
flowchart LR
    PGMQ[(PostgreSQL + PGMQ)]
    Supervisor[Relay supervisor]
    Workers[Queue workers]
    Transform[Transform and validate]
    Broker{Destination broker}
    Kafka[Kafka]
    RabbitMQ[RabbitMQ]
    NATS[NATS / JetStream]
    Complete[Delete or archive]
    DLQ[Optional PGMQ dead-letter queue]

    Supervisor -->|owns lifecycle| Workers
    PGMQ -->|fetch batch| Workers
    Workers --> Transform
    Transform -->|valid messages| Broker
    Transform -->|invalid messages| DLQ
    DLQ -->|write succeeded| Complete
    Broker --> Kafka
    Broker --> RabbitMQ
    Broker --> NATS
    Kafka -->|acknowledged IDs| Complete
    RabbitMQ -->|publisher confirms| Complete
    NATS -->|flush or JetStream acknowledgement| Complete
    Complete --> PGMQ
```

## Delivery model

In normal read modes, workers delete or archive only messages successfully published or written to a configured dead-letter queue. If completion fails, workers back off and the rows can be delivered again after the visibility timeout. Use a stable event ID to deduplicate deliveries.

Core NATS flushes the connection without persisting messages. Use JetStream for durable acknowledgements. The optional `pop` mode removes messages before publishing and requires a dead-letter queue. A crash can still lose messages.

Read [Delivery Guarantees](https://lightsaway.github.io/pgmq-relay/delivery-semantics.html) before using the relay for critical data.

## Quick start

```bash
git clone https://github.com/lightsaway/pgmq-relay.git
cd pgmq-relay
docker compose up -d --wait
docker compose ps
curl --fail http://127.0.0.1:9090/ready
```

The Compose stack includes PostgreSQL with PGMQ, Redpanda, RabbitMQ, NATS, and routes demonstrating all three broker implementations.

Follow the [first-message walkthrough](https://lightsaway.github.io/pgmq-relay/first-message.html) to publish a message, consume it from Kafka, and verify its PGMQ source row was completed.

## Minimal configuration

```toml
default_broker = "kafka"

[pgmq]
connection_url = "postgres://relay:secret@postgres:5432/app"

[brokers.kafka]
type = "kafka"
bootstrap_servers = "kafka:9092"

[[queues]]
queue_name = "outbox"
destination_topic = "events"
key_field = "event_id"
batch_size = 100
visibility_timeout_seconds = 30
```

Validate without connecting to PostgreSQL or a broker:

```bash
pgmq-relay --config config.toml --validate-config
```

See the [configuration guide](https://lightsaway.github.io/pgmq-relay/configuration.html) and broker pages for production settings.

## Install

Download a [Linux or macOS archive](https://github.com/lightsaway/pgmq-relay/releases/latest) or pull the Linux container image for AMD64 or ARM64.

```bash
docker pull ghcr.io/lightsaway/pgmq-relay:0.2.7
```

See the [installation guide](https://lightsaway.github.io/pgmq-relay/install.html) for checksums, configuration and source builds.

## Development

```bash
cargo fmt --all --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked --all-targets --all-features
```

Documentation source lives in `site/src` and is built with mdBook:

```bash
mdbook build
```

See [Build and Contribute](https://lightsaway.github.io/pgmq-relay/contributing.html).
