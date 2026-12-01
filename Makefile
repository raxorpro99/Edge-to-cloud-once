.PHONY: all test chaos lint fmt run demo clean

all: lint test

## Full suite: chaos, contract, edge, observability and adversarial tests.
test:
	cargo test

## Failure-mode scenarios plus the independent adversarial suite.
chaos:
	cargo test --test chaos --test adversarial

lint:
	cargo fmt --check
	cargo clippy --all-targets -- -D warnings

fmt:
	cargo fmt

## Cloud API + dispatcher on 127.0.0.1:8080 (E2C_ADDR / E2C_DATA_DIR override).
run:
	cargo run --release --bin e2c-cloud

## Separate cloud and edge processes: 5 synthetic incidents delivered end to end.
demo:
	cargo build --release --bins
	rm -rf .data/demo && mkdir -p .data
	E2C_DATA_DIR=.data/demo E2C_ADDR=127.0.0.1:18080 ./target/release/e2c-cloud > .data/cloud.log 2>&1 & \
	  CLOUD=$$!; sleep 1; \
	  E2C_DATA_DIR=.data/demo E2C_CLOUD_URL=http://127.0.0.1:18080 E2C_INCIDENTS=5 ./target/release/e2c-edge; \
	  sleep 1; curl -s 'http://127.0.0.1:18080/v1/tenants/tenant-a/queue' | head -c 600; echo; \
	  curl -s http://127.0.0.1:18080/metrics | grep -E '^(events_ingested_total|edge_outbox_backlog|edge_last_seen)'; \
	  kill $$CLOUD

clean:
	cargo clean
	rm -rf .data
