# Send Your First Message

Start the [Compose stack](./quick-start.md) and run these commands from the repository root. The database initialization script sends sample events, so start a consumer at the end of the topic to skip existing records.

## Watch for new events

In the first terminal, start the consumer and leave it running.

```bash
docker compose exec -T redpanda \
  rpk topic consume events.users --offset end
```

## Publish to PGMQ

In a second terminal, send one event to the `user_events` queue. Use a fresh event ID if you repeat the walkthrough.

```bash
docker compose exec -T postgres \
  psql -U postgres -d pgmq_relay -c \
  "SELECT pgmq.send(
     'user_events',
     '{\"event_id\":\"docs-001\",\"user_id\":\"user-42\",\"event\":\"signed_in\"}'::jsonb
   );"
```

PGMQ returns the source message ID.

## Verify Kafka delivery

In the first terminal, find the event with ID `docs-001`. Its Kafka key should be `user-42` because the Compose queue uses `key_field = "user_id"`. Press Ctrl+C to stop the consumer.

## Verify PGMQ completion

The relay deletes the row after Kafka confirms the publish. If the query returns one row, wait a moment and check again.

```bash
docker compose exec -T postgres \
  psql -U postgres -d pgmq_relay -c \
  "SELECT count(*) FROM pgmq.q_user_events
   WHERE message->>'event_id' = 'docs-001';"
```

Expected result:

```text
 count
-------
     0
```

## Check the relay logs

```bash
docker compose logs --since=5m pgmq-relay
```

Look for:

- a batch read from `user_events`
- successful Kafka send or transaction commit
- successful PGMQ deletion

Broker receipt alone is not the full success condition. The source message must also be deleted or archived.
