# Build and test PGMQ Relay

Run commands from the repository root. For prebuilt binaries and container images, see [Install](site/src/install.md).

## Build locally

Install Rust through rustup. The repository pins the toolchain in [rust-toolchain.toml](rust-toolchain.toml). Native dependencies require a C/C++ compiler, Make, CMake, Perl, pkg-config and libcurl development headers.

```bash
cargo build --release --locked
./target/release/pgmq-relay --config config.toml --validate-config
```

The example configuration uses local services. Edit it before starting the binary without `--validate-config`. Validation runs without a database or broker connection.

## Run the example stack

```bash
docker compose up -d --wait
curl --fail http://127.0.0.1:9090/ready
docker compose logs --tail=50 pgmq-relay
```

Follow [Send Your First Message](site/src/first-message.md) to check delivery. Stop the stack with `docker compose down`. Named volumes retain their data.

## Check a change

| Command | Purpose |
|---|---|
| `make ci-quality` | Check formatting and run Clippy with warnings treated as errors |
| `make ci-test` | Test all targets with all features |
| `make ci-docs` | Build mdBook and check local links |
| `make ci-check` | Run the three checks above |
| `make ci-audit` | Check locked dependencies with cargo-audit |
| `make docker-build` | Build the standalone Alpine image as `pgmq-relay:local` |

See [Build and Contribute](site/src/contributing.md) for documentation tools, [Configuration](site/src/configuration.md) for runtime settings and [Publish a Release](site/src/release.md) for packaging.
