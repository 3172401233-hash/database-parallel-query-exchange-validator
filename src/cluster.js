import { ExchangeChannel, BoundedWaitGroup } from './exchange.js';
import { MemoryPool, SpillStore } from './resources.js';
import { DEFAULT_LIMITS } from './config.js';
import { Worker } from './worker.js';
import { FaultPlan } from './faults.js';

/**
 * Cluster — shared runtime fabric: workers, per-query exchange channels,
 * memory pools, spill storage and the fault injector. It also enforces the
 * global waiting-worker bound by capping concurrent in-flight partitions.
 */
export class Cluster {
  constructor(workerCount, limits = DEFAULT_LIMITS) {
    this.limits = limits;
    this.faultPlan = new FaultPlan();
    this.spillStore = new SpillStore(limits.maxSpillBytes);
    /** @type {Map<string, ExchangeChannel>} */
    this.channels = new Map();
    /** @type {Map<string, MemoryPool>} */
    this.memoryPools = new Map();
    /** @type {Map<number, Worker>} */
    this.workers = new Map();
    for (let id = 0; id < workerCount; id++) {
      this.workers.set(id, new Worker(id, this, this.spillStore, limits));
    }
    /** queryId -> current epoch, the global fencing token */
    this.epochs = new Map();
    /** queryId -> maximum concurrent partitions */
    this.concurrencyLimits = new Map();
    this.inFlight = new Map();
    /** Hard-capped queue of workers waiting for a dispatch slot. */
    this.waitGroup = new BoundedWaitGroup(limits.maxWaitingWorkers);
    this.waitingWorkerSamples = [];
  }

  registerQuery(queryId, concurrency) {
    this.channels.set(queryId, new ExchangeChannel(queryId, this.limits));
    this.memoryPools.set(queryId, new MemoryPool(this.limits.exchangeMemoryBytes));
    this.epochs.set(queryId, 0);
    this.concurrencyLimits.set(queryId, concurrency);
    this.inFlight.set(queryId, 0);
  }

  channel(queryId) {
    return this.channels.get(queryId);
  }

  currentEpoch(queryId) {
    return this.epochs.get(queryId);
  }

  bumpEpoch(queryId) {
    const next = (this.epochs.get(queryId) ?? 0) + 1;
    this.epochs.set(queryId, next);
    return next;
  }

  /** Pick a free worker, honouring the per-query concurrency (waiting) bound. */
  acquireWorker(queryId) {
    const inFlight = this.inFlight.get(queryId) ?? 0;
    if (inFlight >= this.concurrencyLimits.get(queryId)) return null;
    for (const worker of this.workers.values()) {
      if (worker.alive && !worker.busy && !worker._currentTask) return worker;
    }
    return null;
  }

  /**
   * Record that a dispatch had to wait. Returns false when the bounded
   * waiting-worker queue is saturated (backpressure to the caller).
   */
  recordWait() {
    const accepted = this.waitGroup.size < this.waitGroup.capacity;
    this.waitGroup.park(() => {});
    this.waitingWorkerSamples.push(this.waitGroup.size);
    return accepted;
  }

  get waitingWorkers() {
    return this.waitGroup.size;
  }

  get maxWaitingObserved() {
    return this.waitGroup.maxObserved;
  }

  countParkedWorkers() {
    let parked = 0;
    for (const worker of this.workers.values()) {
      if (worker.alive && !worker.busy && worker.queryId !== null) parked++;
    }
    return parked;
  }

  markDispatched(queryId, worker) {
    this.inFlight.set(queryId, (this.inFlight.get(queryId) ?? 0) + 1);
    this.waitGroup.releaseOne('dispatched');
  }

  markFinished(queryId) {
    this.inFlight.set(queryId, Math.max(0, (this.inFlight.get(queryId) ?? 1) - 1));
  }

  onWorkerCrash(workerId) {
    const worker = this.workers.get(workerId);
    if (worker && worker.queryId) this.markFinished(worker.queryId);
  }

  /** Restart a dead worker; it reconnects only under the current epoch. */
  restartWorker(workerId, queryId) {
    const worker = this.workers.get(workerId);
    if (!worker) throw new Error(`unknown worker ${workerId}`);
    const epoch = this.currentEpoch(queryId);
    // A restarted worker starts detached; it is re-registered on first
    // dispatch under the current epoch fencing token.
    worker.alive = true;
    worker.busy = false;
    worker.queryId = null;
    worker.epoch = -1;
    worker.reconnect(queryId, epoch, this.channel(queryId), this.memoryPools.get(queryId));
    return worker;
  }

  /** Tear down everything a query owns and verify no references survive. */
  teardown(queryId) {
    const epoch = this.currentEpoch(queryId);
    for (const worker of this.workers.values()) {
      if (worker.queryId === queryId) worker.cancel();
    }
    this.channel(queryId)?.close(epoch);
    this.spillStore.deleteQuery(queryId);
    const pool = this.memoryPools.get(queryId);
    const leaked = pool ? pool.usedBytes : 0;
    this.channels.delete(queryId);
    this.memoryPools.delete(queryId);
    this.epochs.delete(queryId);
    this.concurrencyLimits.delete(queryId);
    this.inFlight.delete(queryId);
    return { leakedBytes: leaked };
  }
}
