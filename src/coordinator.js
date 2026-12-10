import { AggregationState, PartialAggregate } from './aggregator.js';
import { ExchangeChannel } from './exchange.js';
import { FairScheduler } from './scheduler.js';
import { WorkerCrashed } from './worker.js';
import { DEFAULT_LIMITS, PERF_CONTRACTS } from './config.js';

/**
 * Coordinator — owns the authoritative partition-commit ledger for one query
 * and enforces a single valid execution generation (epoch) at any time.
 *
 * Invariants:
 *  1. Every accepted message carries the current epoch; stale traffic is
 *     fenced off at the exchange/aggregator boundary.
 *  2. A partition is committed at most once: committed partitions are never
 *     re-dispatched.
 *  3. Every partition eventually commits: failed/in-flight partitions are
 *     re-queued on restart, never silently dropped.
 *  4. Aggregation state and spill are rebuilt per epoch and cannot mix
 *     generations.
 */
export class Coordinator {
  constructor(queryId, partitions, cluster, limits = DEFAULT_LIMITS) {
    this.queryId = queryId;
    this.partitions = partitions;
    this.cluster = cluster;
    this.limits = limits;

    this.epoch = cluster.currentEpoch(queryId);
    /** partitionId -> commit state */
    this.state = new Map(partitions.map((p) => [p.id, 'pending']));
    /** partitionId -> workerId currently executing it */
    this.inFlight = new Map();
    /** partitionId -> number of attempts (for diagnostics) */
    this.attempts = new Map();
    this.aggregation = new AggregationState(queryId, this.epoch, limits);
    this.committedResults = new Map();
    /** Every row id delivered by a committed partition, exactly once. */
    this.deliveredRowIds = [];

    this.recoveryMs = 0;
    this.restartCount = 0;
    this.rejectedStale = 0;
    this.scheduler = new FairScheduler(limits);
    this.scheduler.enqueue(queryId, partitions.length);
    this._closed = false;
    /** workerId -> { partitionId, promise, settled } */
    this.pendingTasks = new Map();
  }

  get pendingPartitions() {
    return this.partitions.filter((p) => this.state.get(p.id) === 'pending');
  }

  get inFlightPartitions() {
    return [...this.inFlight.keys()];
  }

  /**
   * Run the whole query to completion. Returns the final aggregate and
   * execution telemetry.
   */
  async run() {
    while (!this._isDone()) {
      // Reap anything that finished since the last loop iteration first:
      // crashed workers release their slots only when their task is finalized.
      let handled = this._harvestSettled();
      if (this.pendingTasks.size === 0) {
        // Nothing in flight at all: make sure every worker is reachable.
        this._reconnectDeadWorkers();
      }
      this._dispatchAvailable();
      if (!this._isDone() && this.pendingTasks.size === 0) {
        // Bounded slots are all occupied by busy workers; the waiting group
        // caps how long this queue can grow before backpressure applies.
        this.cluster.recordWait();
        await this._tick();
        continue;
      }
      if (!handled) await this._awaitOne();
    }
    this._closed = true;
    return {
      queryId: this.queryId,
      epoch: this.epoch,
      aggregation: this.aggregation.finalize(),
      committedPartitionIds: [...this.committedResults.keys()].sort((a, b) => a - b),
      telemetry: {
        restarts: this.restartCount,
        recoveryMs: this.recoveryMs,
        rejectedStale: this.rejectedStale + this.aggregation.staleRejected,
        maxBuffered: this.cluster.channel(this.queryId).maxBufferedObserved,
        spillBytes: this.cluster.spillStore.queryBytes(this.queryId),
      },
    };
  }

  _isDone() {
    for (const state of this.state.values()) {
      if (state !== 'committed') return false;
    }
    return this.inFlight.size === 0;
  }

  /** Dispatch every pending partition that fits the bounded worker pool. */
  _dispatchAvailable() {
    let worker = this.cluster.acquireWorker(this.queryId);
    while (worker && this.pendingPartitions.length > 0) {
      const partition = this.pendingPartitions[0];
      this._dispatch(partition, worker);
      worker = this.cluster.acquireWorker(this.queryId);
    }
    this.scheduler.setDepth(this.queryId, this.pendingPartitions.length);
  }

  _dispatch(partition, worker) {
    const epoch = this.cluster.currentEpoch(this.queryId);
    if (worker.queryId !== this.queryId || worker.epoch !== epoch) {
      worker.register(this.queryId, epoch, this.cluster.channel(this.queryId),
        this.cluster.memoryPools.get(this.queryId));
    }
    // The fair scheduler accounts for every dispatch; its starvation and
    // round-robin state is what prevents a hot partition from monopolising
    // the shared worker pool when multiple coordinators run concurrently.
    this.scheduler.recordDispatch(this.queryId);
    this.state.set(partition.id, 'in-flight');
    this.inFlight.set(partition.id, worker.workerId);
    this.attempts.set(partition.id, (this.attempts.get(partition.id) ?? 0) + 1);
    this.cluster.markDispatched(this.queryId, worker);

    const entry = {
      workerId: worker.workerId,
      partitionId: partition.id,
      settled: false,
      outcome: null,
      promise: null,
    };
    entry.promise = worker
      .processPartition(partition, epoch)
      .then((result) => {
        entry.settled = true;
        entry.outcome = { ok: true, result };
      })
      .catch((error) => {
        entry.settled = true;
        entry.outcome = { ok: false, error };
      });
    worker._currentTask = entry;
    this.pendingTasks.set(worker.workerId, entry);
  }

  /** Process every task whose promise has already resolved; never blocks. */
  _harvestSettled() {
    let handled = false;
    for (const [workerId, entry] of [...this.pendingTasks]) {
      if (!entry.settled) continue;
      this.pendingTasks.delete(workerId);
      this._finalizeTask(workerId, entry);
      handled = true;
    }
    return handled;
  }

  /** Block until at least one task settles, then finalize it. */
  async _awaitOne() {
    const pending = [...this.pendingTasks.values()].filter((entry) => !entry.settled);
    if (pending.length === 0) {
      await this._tick();
      return;
    }
    await Promise.race(pending.map((entry) => entry.promise));
    this._harvestSettled();
  }

  _finalizeTask(workerId, entry) {
    const worker = this.cluster.workers.get(workerId);
    if (worker) worker._currentTask = null;
    this.cluster.markFinished(this.queryId);
    this.inFlight.delete(entry.partitionId);

    const outcome = entry.outcome;
    if (outcome.ok) {
      this._commit(outcome.result);
    } else if (outcome.error instanceof WorkerCrashed) {
      this._handleWorkerCrash(outcome.error, entry.partitionId);
    } else {
      throw outcome.error;
    }

    // Deterministic coordinator fail-over immediately after this boundary.
    if (this.cluster.faultPlan.shouldRestartCoordinator(entry.partitionId)) {
      this._restartCoordinator();
    }
  }

  /**
   * Idempotent commit. The ledger check makes replay impossible: a result
   * whose partition is already committed is ignored.
   */
  _commit(result) {
    const partitionId = result.partitionId;
    if (this.state.get(partitionId) === 'committed') {
      this.rejectedStale++;
      return;
    }
    if (result.epoch !== this.epoch) {
      this.rejectedStale++;
      return;
    }
    const merge = this.aggregation.applyPartial(result.partial, result.epoch);
    if (merge === 'stale') {
      this.rejectedStale++;
      return;
    }
    if (merge === 'overflow') {
      throw new Error(`merge memory bound exceeded at partition ${partitionId}`);
    }
    this.state.set(partitionId, 'committed');
    this.committedResults.set(partitionId, result);
    if (Array.isArray(result.rowIds)) this.deliveredRowIds.push(...result.rowIds);
  }

  _handleWorkerCrash(error, partitionId) {
    // The partition never committed, so it returns to the pending queue and
    // will be retried — it cannot be silently skipped.
    if (this.state.get(partitionId) !== 'committed') {
      this.state.set(partitionId, 'pending');
    }
  }

  /**
   * Coordinator fail-over: fence the old epoch, reclaim its resources, then
   * rebuild bookkeeping under a fresh epoch. Already committed partitions
   * stay committed (their durable ledger survives); in-flight work is
   * invalidated and re-queued.
   */
  _restartCoordinator() {
    const startedAt = process.hrtime.bigint();
    const oldEpoch = this.epoch;
    this.restartCount++;

    // 1. Fence the old generation: drop its buffered batches and spill.
    this.cluster.channel(this.queryId).close(oldEpoch);
    this.cluster.spillStore.deleteEpoch(this.queryId, oldEpoch);
    const reclaimedBytes = this.cluster.memoryPools.get(this.queryId).reclaimEpoch(oldEpoch);

    // 2. Cancel every worker still operating under the old epoch; they must
    //    release all exchange references before reconnecting under the new one.
    for (const worker of this.cluster.workers.values()) {
      if (worker.alive && worker.epoch === oldEpoch) {
        worker.cancel();
      }
    }

    // 3. Open the new generation with a fresh channel and aggregation state.
    const newEpoch = this.cluster.bumpEpoch(this.queryId);
    this.cluster.channels.set(this.queryId, new ExchangeChannel(this.queryId, this.limits));
    this.epoch = newEpoch;
    this.aggregation = new AggregationState(this.queryId, newEpoch, this.limits);

    // 4. Re-queue everything that had not durably committed; clear stale
    //    in-flight markers left by the dead attempt.
    for (const [partitionId, state] of this.state) {
      if (state !== 'committed') this.state.set(partitionId, 'pending');
    }
    this.inFlight.clear();
    this.pendingTasks.clear();
    for (const worker of this.cluster.workers.values()) worker._currentTask = null;

    // Committed partial aggregates are rebuilt into the fresh table so the
    // new attempt's aggregation state is internally consistent. The ledger
    // guarantees these partitions are never re-executed, so their data is
    // carried forward exactly once, re-tagged to the current epoch.
    for (const result of this.committedResults.values()) {
      const rebuilt = new PartialAggregate(newEpoch);
      rebuilt.groups = new Map(result.partial.groups);
      this.aggregation.applyPartial(rebuilt, newEpoch);
    }

    const elapsedMs = Number(process.hrtime.bigint() - startedAt) / 1e6;
    this.recoveryMs += elapsedMs;
    if (elapsedMs > PERF_CONTRACTS.maxRecoveryMs) {
      throw new Error(`recovery ${elapsedMs}ms exceeded ${PERF_CONTRACTS.maxRecoveryMs}ms budget`);
    }
    return { oldEpoch, newEpoch, reclaimedBytes, elapsedMs };
  }

  _reconnectDeadWorkers() {
    for (const worker of this.cluster.workers.values()) {
      if (!worker.alive) {
        this.cluster.restartWorker(worker.workerId, this.queryId);
      }
    }
  }

  async _tick() {
    await new Promise((resolve) => setImmediate(resolve));
  }
}
