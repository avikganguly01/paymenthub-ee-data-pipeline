#!/usr/bin/env bash
# Replays importer-rdbms dead letters (PHEE-554): copies records from the dead-letter topic to the retry topic, which
# the importer reads alongside zeebe-export. importer-es and other zeebe-export consumers never see them.
#
# Run it where the Kafka CLI is, e.g. in the broker pod:
#   kubectl -n paymenthub exec -i kafka-controller-0 -c kafka -- bash -s -- --all < replay-dead-letters.sh
#   kubectl -n paymenthub exec -i kafka-controller-0 -c kafka -- bash -s -- --key 1-4503599627370512 < replay-dead-letters.sh
#
# Options:
#   --all               every record on the dead-letter topic
#   --key KEY           only records with this key (the exporter's <partition>-<position>); repeatable
#   --bootstrap HOST    the brokers (default localhost:9092)
#   --dlq TOPIC         default zeebe-export.importer-rdbms.dlq
#   --retry TOPIC       default zeebe-export.importer-rdbms.retry
#   --dry-run           list what would be replayed, copy nothing
#
# Each record keeps its key, value and headers. If it fails again, the importer dead-letters it once more with
# replay-count raised by one. The dead-letter topic keeps every record until its retention ends, so --all also
# replays records that were replayed before; importing a record twice changes nothing.
set -euo pipefail

bootstrap=localhost:9092
dlq=zeebe-export.importer-rdbms.dlq
retry=zeebe-export.importer-rdbms.retry
all=false
dry_run=false
keys=()

while [ $# -gt 0 ]; do
  case "$1" in
    --all) all=true ;;
    --key) keys+=("$2"); shift ;;
    --bootstrap) bootstrap="$2"; shift ;;
    --dlq) dlq="$2"; shift ;;
    --retry) retry="$2"; shift ;;
    --dry-run) dry_run=true ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
  shift
done

if [ "$all" = false ] && [ ${#keys[@]} -eq 0 ]; then
  echo "give --all or at least one --key" >&2
  exit 2
fi

bin=${KAFKA_BIN:-}
if [ -z "$bin" ]; then
  if command -v kafka-console-consumer.sh >/dev/null; then
    bin=$(dirname "$(command -v kafka-console-consumer.sh)")
  else
    bin=/opt/bitnami/kafka/bin
  fi
fi

tab=$'\t'
work=$(mktemp)
trap 'rm -f "$work"' EXIT

# headers<TAB>key<TAB>value, one record per line (the exporter writes compact JSON, so a value has no raw newline or tab)
# the topic must be reachable: with a wrong --bootstrap the consumer would just read nothing, and "replayed 0" would
# look like there was nothing to replay
"$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --describe --topic "$dlq" >/dev/null || {
  echo "can't describe $dlq on $bootstrap" >&2
  exit 1
}
# it exits non-zero when --timeout-ms ends the read, which is how every read ends: its errors still show
"$bin/kafka-console-consumer.sh" --bootstrap-server "$bootstrap" --topic "$dlq" --from-beginning --timeout-ms 10000 \
  --property print.headers=true --property print.key=true --property key.separator="$tab" > "$work" || true

selected=$(mktemp)
trap 'rm -f "$work" "$selected"' EXIT
while IFS= read -r line; do
  key=$(printf '%s' "$line" | cut -f2)
  if [ "$all" = true ]; then
    printf '%s\n' "$line"
  else
    for wanted in "${keys[@]}"; do
      if [ "$key" = "$wanted" ]; then printf '%s\n' "$line"; break; fi
    done
  fi
done < "$work" > "$selected"

count=$(wc -l < "$selected" | tr -d ' ')
echo "dead letters on $dlq: $(wc -l < "$work" | tr -d ' '); selected: $count"
if [ "$dry_run" = true ]; then
  cut -f1,2 "$selected"
  exit 0
fi
if [ "$count" -gt 0 ]; then
  "$bin/kafka-console-producer.sh" --bootstrap-server "$bootstrap" --topic "$retry" \
    --property parse.headers=true --property parse.key=true --property key.separator="$tab" < "$selected"
fi
echo "replayed $count record(s) to $retry"
