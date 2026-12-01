.PHONY: all test chaos lint fmt run clean

all: lint test

## Full suite: chaos + contract + edge + observability tests.
test:
	cargo test

## Only the failure-mode scenarios.
chaos:
	cargo test --test chaos

lint:
	cargo fmt --check
	cargo clippy --all-targets -- -D warnings

fmt:
	cargo fmt

## Cloud API + dispatcher on 127.0.0.1:8080 (E2C_ADDR / E2C_DATA_DIR override).
run:
	cargo run --release --bin e2c-cloud

clean:
	cargo clean
	rm -rf .data
