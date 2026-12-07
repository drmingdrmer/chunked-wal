COVERAGE_MIN_LINES ?= 90

all: test lint doc

test:
	cargo test

build:
	cargo build --release

bench:
	cargo bench

bench-flush-policy:
	cargo bench --bench wal -- flush-policy

check:
	RUSTFLAGS="-D warnings" cargo check

lint: fmt clippy

fmt:
	cargo fmt

clippy:
	cargo clippy --no-deps --all-targets -- -D warnings

doc:
	RUSTDOCFLAGS="-D warnings" cargo doc --all --no-deps

coverage:
	cargo llvm-cov --workspace --all-targets \
		--fail-under-lines $(COVERAGE_MIN_LINES)

clean:
	cargo clean

.PHONY: all test build bench bench-flush-policy check lint fmt clippy doc coverage clean
