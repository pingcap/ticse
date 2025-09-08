set -ex
for i in $(seq 100); do
  LOG_LEVEL=DEBUG RUST_BACKTRACE=1 LOG_FILE=test.log cargo nextest run -p tests --test cloud_integrations --nocapture test_isolated_follower_leader_does_not_change
done
