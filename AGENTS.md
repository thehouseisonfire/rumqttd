# Repository Guidelines

## Project Structure

The Rust 2024 workspace supports Rust 1.89 and newer. The broker package is `rumqttd-next`. Its library and binary are both named `rumqttd`.

- `rumqttd/src/server/` and `rumqttd/src/link/` handle listeners and connections. MQTT 3.1.1 and 5 wire handling lives in `rumqttd/src/protocol/v4/` and `rumqttd/src/protocol/v5/`. Both versions share the router in `rumqttd/src/router/`.
- `rumqttd-store/` implements the protocol-independent segmented log. Runnable examples and the sample broker configuration live in `rumqttd/examples/` and `rumqttd/rumqttd.toml`. Router benchmark scenarios are in `benchmarks/scenarios/`.

## Build and Development Commands

Run these from the repository root.

- `cargo build --locked --workspace` builds the broker, store, and benchmark packages.
- `cargo run --locked -p rumqttd-next -- -c rumqttd/rumqttd.toml` starts the broker on ports 1883 (MQTT 3.1.1) and 1884 (MQTT 5).
- `cargo test --locked --workspace` runs the workspace test suite.
- `python3 scripts/check-spec.py` validates MQTT requirement references. `python3 scripts/check-markdown-links.py` checks local documentation links.

## Coding Style

Format with `cargo fmt --all` and run `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`.

## Testing

Keep unit tests next to the code under `#[cfg(test)]` and broker integration tests in `rumqttd/tests/`. Name tests for the behavior they verify, such as `stalled_subscriber_resumes_without_blocking_other_deliveries`. Use Tokio tests, loopback with OS-assigned ports, and bounded waits for network cases. Synchronize on acknowledgements. Test both MQTT versions when shared routing changes and consult the [MQTT requirement indexes](docs/spec/README.md). CI reports coverage through Coveralls without a configured minimum.

## Commits and Pull Requests

Use Conventional Commit titles for squash-merged PRs, for example `fix(router): resume stalled subscribers`. Describe what changed, why, and how it was tested. Link related issues and include contributor sign-offs and attribution. Record user-facing changes in `rumqttd/CHANGELOG.md` and document breaking changes in `MIGRATION.md`.
