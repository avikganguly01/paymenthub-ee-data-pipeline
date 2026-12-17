# payment-hub-ee
Payment Hub Enterprise Edition middleware for integration to real-time payment systems. 
#Auto-Trigger

## Failed records (PHEE-554)

The importer reads `zeebe-export` (and the retry topic below) one record at a time, in order, and imports each record in
one database transaction. When a record fails to import, the importer decides whether to retry it or park it.

**Transient failures are retried, never skipped.** These are failures of the database, not the record: a lost
connection (SQLState class 08), a pool or transaction that can't be had, a lock wait timeout (MySQL 1205) or a deadlock
(1213, SQLState 40001).
- The same record is retried in place, waiting 1 s, then 2 s, doubling up to 30 s. The offset doesn't move, so order is kept.
- Each attempt logs one WARN line: the record's key, the tenant, the attempt number and the cause.
- After 4 minutes (`importer.failure.in-place-retry-limit`, which must stay below the consumer's 5-minute
  `max.poll.interval.ms`) the stream thread is replaced. The new thread resumes from the last committed offset and
  retries the record again, until the database is back.
- The readiness check (`/ready` on port 5000) fails once the importer has been retrying for more than 2 minutes
  (`importer.failure.unready-after`). The liveness check (`/`) doesn't: restarting the pod wouldn't bring a database back.

**Cross-tenant wait:** `zeebe-export` has one partition, and one thread imports every tenant in order. While one
tenant's database is down, every tenant's import waits. Nothing is lost. Isolating tenants (a per-tenant parking topic,
or a re-keyed and partitioned topic) is a scaling design, not done here.

**Permanent failures are dead-lettered.** Anything else is a problem with the record: it isn't JSON, its tenant has no
database configured, it breaks a constraint, or the mapping code fails on it.
- The record goes, unchanged and under its own key, to `zeebe-export.importer-rdbms.dlq`
  (`importer.failure.dead-letter-topic`). Kafka Streams commits the offset only after that write is acknowledged.
- Headers say why: `dlq-source-topic`, `dlq-source-partition`, `dlq-source-offset`, `dlq-tenant`, `dlq-bpmn`,
  `dlq-exception` (the exception classes, and any SQL state and error code; no messages, because they can quote the
  record's values), `dlq-failed-at` (epoch milliseconds), `dlq-importer-version` and `replay-count`.
- Each dead letter logs one ERROR line. Alert on it: any dead letter needs an operator.
- The records after it are imported as usual.

**Replay.** Once the cause is fixed, copy the dead letters to `zeebe-export.importer-rdbms.retry`
(`importer.failure.retry-topic`), which the importer reads through the same import path:

```bash
kubectl -n paymenthub exec -i kafka-controller-0 -c kafka -- bash -s -- --all < scripts/replay-dead-letters.sh
kubectl -n paymenthub exec -i kafka-controller-0 -c kafka -- bash -s -- --key 1-4503599627370512 < scripts/replay-dead-letters.sh
```

The script reports how many records it copied (`--dry-run` lists them). Replay doesn't write to `zeebe-export`, so
importer-es and other consumers never see a record twice. A record that fails again goes back to the dead-letter topic
with `replay-count` raised by one.

**Deploy order:** the bff (tenant migration V49, `tasks.RECORD_POSITION`) before this importer. Otherwise every JOB
record fails on the missing column, counts as permanent and is dead-lettered (replay them after the bff is up). A wrong
database password or a missing schema is permanent too: fix the configuration, then replay.

**Importing a record twice changes nothing.** A replaced thread re-imports up to one commit interval (1 s) of records,
and a replay re-imports by design. Variables already ignore an older record (PHEE-525). A task (a JOB record) is skipped
if a row with its workflow instance key and record position is stored (bff tenant migration V49).

**Topics.** The importer creates the retry and dead-letter topics at startup if they don't exist: one partition, and a
30-day retention (`importer.failure.topic-retention`), so dead letters outlast Kafka's 7-day default. A deployment can
provision them itself instead. Both topics hold the same data as `zeebe-export`, payer and payee identifiers included,
and need the same access controls.
