# Setup

## Prerequisites

- Rust toolchain (see `rust-toolchain.toml` for the required version)
- Git LFS for test data

## Clone and Setup

Clone the repository and set up test data:

```bash
git clone https://github.com/datafusion-contrib/datafusion-distributed
cd datafusion-distributed
git lfs install
git lfs checkout
```

## Pre-commit Hook Setup

Install the pre-commit hook to catch issues before committing:

### paste the echo command into your terminal

```bash
echo '#!/bin/sh
set -e
echo "Running cargo fmt..."
cargo fmt --all -- --check
echo "Running cargo clippy..."
cargo clippy --workspace --all-targets --all-features -- -D warnings
echo "All pre-commit checks passed!"' > .git/hooks/pre-commit

# make sure the file is executable
chmod +x .git/hooks/pre-commit
```

This prevents committing invalid code and catches linting issues early, so you don't need to wait for CI feedback.

## Running Examples

```bash
# In-memory cluster example
cargo run -p datafusion-distributed-examples --example in_memory_cluster -- 'SELECT * FROM weather LIMIT 10'

# Localhost workers (requires starting workers first in separate terminals)
cargo run -p datafusion-distributed-examples --example localhost_worker -- 8080 --cluster-ports 8080,8081
cargo run -p datafusion-distributed-examples --example localhost_run -- 'SELECT * FROM weather LIMIT 10' --cluster-ports 8080,8081
```

## Resources

- [Examples directory](https://github.com/datafusion-contrib/datafusion-distributed/tree/main/examples) - Full working examples
- [Integration tests](https://github.com/datafusion-contrib/datafusion-distributed/tree/main/datafusion/distributed/tests) - Feature-specific examples
