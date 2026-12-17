# Deploy

## Container example

```bash
docker run -d \
  --name pgmq-relay \
  --restart unless-stopped \
  -p 127.0.0.1:9090:9090 \
  -e RUST_LOG=pgmq_relay=info \
  -e LOG_FORMAT=json \
  -v /etc/pgmq-relay/config.toml:/etc/pgmq-relay/config.toml:ro \
  -v /etc/pgmq-relay/certs:/certs:ro \
  ghcr.io/lightsaway/pgmq-relay:0.2.7
```

The release image runs as UID and GID 10001. Grant this user read access to the mounted configuration and any certificates. Adjust the certificate mount to match your broker settings. Pin a version or image digest for reproducible rollbacks.

The image uses `scratch` and has no shell or HTTP client. Configure probes from outside the container.

## Kubernetes probe example

```yaml
livenessProbe:
  httpGet:
    path: /health
    port: 9090
readinessProbe:
  httpGet:
    path: /ready
    port: 9090
```

Do not use `/health` as the readiness probe. It intentionally reports process liveness, while `/ready` reports whether workers started and PGMQ completion is currently permitted.

## Shutdown

The relay handles Ctrl+C (SIGINT) and, on Unix, SIGTERM. It lets workers finish in-flight batches up to the shutdown deadline.

```bash
pgmq-relay --config config.toml --shutdown-timeout 30
```

Container orchestrators should provide at least the same termination grace period.

## Capacity considerations

- Each queue creates `parallelism` workers.
- Each worker owns a broker connection.
- RabbitMQ creates `pool_size` channels per worker.
- PostgreSQL connections are shared through a pool capped by `pgmq.max_connections`.
- Long-polling calls can hold PostgreSQL connections while waiting.

Increase parallelism only after measuring broker latency, PostgreSQL connection use, and duplicate behavior.

## Secrets

Configuration contains database and broker credentials. Mount it as a secret or generate it at deployment time. Restrict file permissions and avoid logging full connection URLs.
