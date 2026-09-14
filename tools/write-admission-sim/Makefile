.PHONY: format clippy test
format:
	cargo fmt --all -- --check
clippy:
	cargo clippy --offline --all-targets -- -D warnings
test:
	cargo test --offline
