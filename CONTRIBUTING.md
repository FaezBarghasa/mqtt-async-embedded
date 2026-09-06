# Contributing to `mqtt-async-embedded`

Thank you for your interest in contributing to `mqtt-async-embedded`!

This project aims to be the fastest, safest, and most reliable MQTT ecosystem in pure Rust, spanning bare-metal `no_std`/`no_alloc` microcontrollers to high-throughput Tokio gateways and UI dashboards.

---

## 🛑 Non-Negotiable Safety & Quality Invariants

All contributions must adhere to the following standards:

1. **`#![forbid(unsafe_code)]`**:
   - Every crate in the workspace must strictly enforce `#![forbid(unsafe_code)]`.
   - Any PR introducing `unsafe` code will be rejected.
2. **`no_std` and `no_alloc` Compatibility**:
   - `crates/mqtt-core`, `crates/mqtt-packet`, `crates/mqtt-storage`, and `crates/mqtt-embedded` must compile without standard library (`std`) and without heap allocation (`alloc`).
   - Memory must be bounded and statically allocated via generics (e.g. static buffers and `heapless` collections).
3. **Zero `unwrap()` in Production Paths**:
   - All errors must be propagated using descriptive `Result` and `Option` error types.
   - Tests and benchmarks may use `unwrap()` / `expect()`.
4. **Minimum Supported Rust Version (MSRV)**:
   - The project strictly supports **Rust 1.85.0** (Rust 2024 edition).
   - Ensure all code builds cleanly under the MSRV toolchain.

---

## Development Workflow

### 1. Verification Commands

Before opening a pull request, run the following verification steps:

```bash
# 1. Format check
cargo fmt --all -- --check

# 2. Clippy linter with strict warning denial
cargo clippy --workspace --all-targets --all-features -- -D warnings

# 3. Unit and integration tests
cargo test --workspace --all-features

# 4. Bare-metal no_std compilation (ARM Cortex-M4F/M7)
cargo build -p mqtt-packet -p mqtt-core -p mqtt-storage -p mqtt-embedded \
    --target thumbv7em-none-eabihf --no-default-features
```

### 2. Adding Features or Fixes

- **Code Changes**: Keep changes focused and include corresponding unit tests or property-based tests (`proptest`).
- **Commits**: Use clear, conventional commit messages (e.g., `feat(packet): add strict flag validation`, `fix(tokio): handle graceful shutdown timeout`).

---

## Code of Conduct

Please treat all contributors and maintainers with respect. We follow the [Contributor Covenant Code of Conduct](CODE_OF_CONDUCT.md).
