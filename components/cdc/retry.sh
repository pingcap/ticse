set -x
for i in $(seq 100); do
  cargo nextest run test_cdc_1pc
done
