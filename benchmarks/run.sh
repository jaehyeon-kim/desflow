#!/usr/bin/env bash
# Measures every table of the page Speed Figures of the docs, on new and empty services of odctl.
# `bash benchmarks/run.sh` prints the tables and keeps them in benchmarks/results.md.
# `bash benchmarks/run.sh 1` is a short trial with one round, whose figures vary more. It
# keeps them in benchmarks/results-trial.md, which git ignores.
set -euo pipefail
cd "$(dirname "$0")/.."

rounds=${1:-15}
few=$((rounds < 5 ? rounds : 5))  # for the long runs
results=benchmarks/results${1:+-trial}.md
python=(uv run --frozen --all-extras python)
odctl=(uvx odctl)
profiles=(kafka-lite postgres valkey)

if [ -n "$(docker ps -q)" ]; then
  echo "Stop these containers first, because they slow the measurement down:" >&2
  docker ps --format '  {{.Names}}' >&2
  exit 1
fi
# Kafka's own tool runs last, so a missing Java would show only after all the other tables.
# Kafka's programs take the Java of JAVA_HOME first
javac="${JAVA_HOME:+$JAVA_HOME/bin/}javac"
version=$("$javac" -version 2>&1 | sed -n 's/^javac \([0-9]*\).*/\1/p') || true
if [ "${version:-0}" -lt 17 ]; then
  echo "Install a JDK of version 17 or later first: kafka-producer-perf-test needs it." >&2
  exit 1
fi
# The addresses of odctl, whatever the shell has set
unset KAFKA_BOOTSTRAP_SERVERS SCHEMA_REGISTRY_URL POSTGRES_URL REDIS_URL
remove() { "${odctl[@]}" down "${profiles[@]}" --volumes --yes >&2; }
# Data that earlier work has left would slow the services down
remove
trap remove EXIT

{
  echo "# desflow $("${python[@]}" -c 'import desflow; print(desflow.__version__)'), $(date +%F), $rounds rounds for the statistics and $few for the other rows"
  printf '\n%s, %s\n' "$(uname -sm)" "$("${python[@]}" --version)"

  # The statistics need no service, so they are measured before any starts
  for level in none minimal basic typical all; do
    printf '\n## Statistics: %s\n\n' "$level"
    "${python[@]}" benchmarks/sinks.py none --stats "$level" --rounds "$rounds"
  done

  "${odctl[@]}" up "${profiles[@]}" >&2
  # odctl gives Redis 512 MB, and the records of a long run need more
  docker update --memory 8g --memory-swap 8g valkey >&2
  # The table of Kafka: every program sends the same records, one table after the other
  printf '\n## Kafka: without a Model\n\n'
  # Kafka's kafka-producer-perf-test, copied from the container, and the Python client
  "${python[@]}" benchmarks/kafka_clients.py --rounds "$few"
  printf '\n## Kafka: One Run\n\n'
  "${python[@]}" benchmarks/sinks.py kafka kafka-avro --rounds "$few"
  printf '\n## Kafka: Split\n\n'
  "${python[@]}" benchmarks/split.py --rounds "$few" \
    --store redis://user:password@127.0.0.1:6379/0

  printf '\n## Other Sinks\n\n'
  "${python[@]}" benchmarks/sinks.py --rounds "$few"
} | tee "$results"
