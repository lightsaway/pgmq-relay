# Install PGMQ Relay

To try the relay with local queues and brokers, follow the [Docker Compose quick start](./quick-start.md). To connect to existing services, choose a container or a binary below.

## Before you start

- Create the source queues and any dead-letter queues in PostgreSQL. The Compose example uses PGMQ 1.11.1.
- Make sure the relay can reach PostgreSQL and each configured broker. For JetStream, create a stream that covers the destination subject.
- Save the [minimal configuration](./configuration.md#minimal-configuration) as `config.toml` and replace the example addresses and credentials. Use hostnames reachable from the relay.

## Linux container

The [release image](https://github.com/lightsaway/pgmq-relay/pkgs/container/pgmq-relay) supports AMD64 and ARM64. Pin a version for deployment. The tags `latest`, `0` and `0.2` can change.

```bash
image=ghcr.io/lightsaway/pgmq-relay:0.2.7
docker pull "$image"
docker run --rm \
  -v "$PWD/config.toml:/etc/pgmq-relay/config.toml:ro" \
  "$image" pgmq-relay --config /etc/pgmq-relay/config.toml --validate-config
```

Validation checks local configuration. The relay checks configured dead-letter queues and broker connectivity at startup. See [Deploy](./deployment.md) to run the service.

## Linux and macOS binaries

Choose an archive from [GitHub Releases](https://github.com/lightsaway/pgmq-relay/releases/latest) and download its matching `.sha256` file into the same directory.

| System | Target |
|---|---|
| Linux, Intel or AMD 64-bit | `x86_64-unknown-linux-gnu` |
| Linux, ARM64 | `aarch64-unknown-linux-gnu` |
| macOS, Intel | `x86_64-apple-darwin` |
| macOS, Apple silicon | `aarch64-apple-darwin` |

For example, on Linux x86-64, run the following from the directory containing your downloads and configuration. Adjust the archive name for your platform. On macOS, use `shasum -a 256 -c` in place of `sha256sum -c`.

```bash
archive=pgmq-relay-v0.2.7-x86_64-unknown-linux-gnu.tar.gz
sha256sum -c "$archive.sha256" &&
  tar -xzf "$archive" &&
  "./${archive%.tar.gz}/pgmq-relay" --config config.toml --validate-config
```

After validation, run the same binary without `--validate-config`. The archive also includes an example configuration in its extracted directory.

## Build from source

The repository pins Rust 1.96.0. Install a C/C++ toolchain, CMake, Make, Perl, pkg-config and libcurl development headers for the native dependencies.

```bash
git clone https://github.com/lightsaway/pgmq-relay.git
cd pgmq-relay
cargo build --release --locked
./target/release/pgmq-relay --config config.toml --validate-config
```

To build a local Alpine image instead, run `docker build -t pgmq-relay:local .` from the checkout.
