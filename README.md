# Database Parallel Query Exchange Validator

A dependency-free simulation of a fault-tolerant parallel query exchange
engine, plus a test-suite that proves the recovery and resource contracts
that the broken implementation violated.

The scenario under test: during a parallel query the exchange coordinator and
some workers restart at the same time. The old attempt has already pushed
partition output downstream, the new attempt restarts from other partitions,
and spill files still belong to the old query generation. Without fencing
this produces duplicate rows, missing rows, wrong aggregates and memory that
the dead attempt never releases, blocking unrelated queries.

## Correctness contracts

Every contract below is enforced in code and asserted by `node --test`:

1. **One valid generation per query.** Each query has a monotonically
   increasing epoch. The exchange channel, aggregation state, spill files and
   worker reservations are all tagged with an epoch; stale traffic is
   rejected at the boundary (`src/exchange.js`, `src/aggregator.js`,
   `src/resources.js`).
2. **Committed partitions are never replayed.** The coordinator keeps a
   durable commit ledger. A result whose partition is already committed is
   ignored, even if a zombie worker delivers it twice (`src/coordinator.js`).
3. **Unfinished partitions are never silently skipped.** Any partition that
   crashes or is invalidated by a fail-over returns to the pending queue and
   is retried until it commits.
4. **Spill and aggregation state match the current attempt.** Coordinator
   fail-over deletes the old epoch's spill and buffered batches, reclaims its
   memory and builds fresh generation-bound state. Reading a spill file with
   the wrong epoch throws.
5. **Cancelled workers release every exchange reference.** Workers hold
   reference-counted `ExchangeRef` handles; `cancel()`/crash drops them all
   and frees every memory reservation, so no other query can be blocked.

## Resource bounds (real, not advisory)

All limits live in `src/config.js` and are enforced at runtime:

- Exchange batch buffer: `maxBufferedBatches` — a full queue spills to disk
  instead of growing unbounded or deadlocking.
- Spill bytes per query: `maxSpillBytes` — writes beyond the quota fail
  explicitly rather than filling the disk.
- Waiting workers: `maxWaitingWorkers` — a `BoundedWaitGroup` caps the
  parked-worker queue and reports backpressure.
- Merge memory: `maxMergeRows` — the aggregation hash table rejects overflow.
- Exchange memory: `exchangeMemoryBytes` — the `MemoryPool` rejects
  over-limit reservations and reclaims everything owned by a dead epoch.
- Scheduling fairness: credit-based round-robin across queries with starvation
  promotion, so one hot partition cannot starve every other query
  (`src/scheduler.js`).

## Performance contracts

- Recovery from coordinator fail-over stays under 10 seconds (measured in
  the test-suite; the simulated fail-over completes in sub-millisecond time).
- Under skewed load with injected restarts, trimmed P95 query latency rises
  by at most 20% versus a clean baseline.
- Throughput stays at or above 75% of the baseline.

## Layout

```
src/
  config.js       hard resource limits and performance contracts
  resources.js    MemoryPool (epoch-tagged) and generation-safe SpillStore
  exchange.js     BoundedWaitGroup and epoch-fenced ExchangeChannel
  aggregator.js   epoch-bound AggregationState and worker PartialAggregate
  worker.js       Worker, reference-counted ExchangeRef, WorkerCrashed
  scheduler.js    fair cross-query scheduler with starvation promotion
  faults.js       deterministic FaultPlan (worker crash / coordinator restart)
  workload.js     deterministic data generator and independent oracle
  cluster.js      shared workers, channels, pools, spill and fencing tokens
  coordinator.js  commit ledger, fail-over, retry orchestration
  engine.js       thin façade wiring a query together
test/             35 tests across correctness, fencing, bounds, recovery, perf
bench/benchmark.js  prints the P95 / throughput / recovery report
```

## Run

```bash
npm test     # 35 assertions, no external dependencies (Node >= 20)
npm run bench # JSON report with pass/fail against the performance contracts
```

The benchmark exits non-zero if any performance contract is violated.
