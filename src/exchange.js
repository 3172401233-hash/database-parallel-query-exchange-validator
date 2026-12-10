import { DEFAULT_LIMITS } from './config.js';

/**
 * BoundedWaitGroup — a queue of parked producers/consumers with a hard cap.
 * When the cap is reached the caller receives backpressure instead of an
 * ever-growing wait list, which is what gives "waiting workers" a real bound.
 * The exchange layer parks workers only on memory pressure; a full batch
 * queue spills to disk rather than blocking (see worker._flush).
 */
export class BoundedWaitGroup {
  constructor(capacity = DEFAULT_LIMITS.maxWaitingWorkers) {
    this.capacity = capacity;
    this.waiters = [];
    this.maxObserved = 0;
  }

  get size() {
    return this.waiters.length;
  }

  /** @returns {Promise<boolean>} false when the wait group itself is full */
  park(resolver) {
    if (this.waiters.length >= this.capacity) {
      return Promise.resolve(false);
    }
    this.waiters.push(resolver);
    this.maxObserved = Math.max(this.maxObserved, this.waiters.length);
    return Promise.resolve(true);
  }

  releaseOne(payload) {
    const resolver = this.waiters.shift();
    if (resolver) resolver(payload);
    return resolver !== undefined;
  }

  releaseAll(payload) {
    const pending = this.waiters.splice(0);
    for (const resolver of pending) resolver(payload);
    return pending.length;
  }
}

/**
 * ExchangeChannel — the shuffle/exchange buffer for one query. All batches
 * carry the producing epoch. Stale-epoch traffic (from an aborted attempt or
 * a zombie worker) is refused at the boundary rather than merged downstream.
 */
export class ExchangeChannel {
  constructor(queryId, limits = DEFAULT_LIMITS) {
    this.queryId = queryId;
    this.limits = limits;
    /** @type {Array<{epoch:number, partitionId:number, seq:number, rows:Array}>} */
    this.batches = [];
    this.closedEpoch = null;
    this.staleRejected = 0;
    this.maxBufferedObserved = 0;
  }

  get buffered() {
    return this.batches.length;
  }

  /**
   * Push one batch. Returns:
   *  - 'accepted'
   *  - 'stale'    : batch comes from an aborted epoch
   *  - 'full'     : buffer and waiter queue are both saturated (backpressure)
   */
  push(batch, epoch) {
    if (this.closedEpoch !== null && epoch <= this.closedEpoch) return 'stale';
    if (batch.epoch !== epoch) {
      this.staleRejected++;
      return 'stale';
    }
    if (this.batches.length >= this.limits.maxBufferedBatches) {
      return 'full';
    }
    this.batches.push(batch);
    this.maxBufferedObserved = Math.max(this.maxBufferedObserved, this.batches.length);
    return 'accepted';
  }

  /** Pop the next batch belonging to `epoch`; stale batches are discarded. */
  pop(epoch) {
    while (this.batches.length > 0) {
      const batch = this.batches.shift();
      if (batch.epoch !== epoch) {
        this.staleRejected++;
        continue;
      }
      return batch;
    }
    return null;
  }

  drainStale(epoch) {
    const before = this.batches.length;
    this.batches = this.batches.filter((b) => b.epoch === epoch);
    this.staleRejected += before - this.batches.length;
    return before - this.batches.length;
  }

  close(epoch) {
    this.closedEpoch = epoch;
    this.drainStale(epoch);
  }
}
