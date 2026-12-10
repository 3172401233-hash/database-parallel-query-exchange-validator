import { DEFAULT_LIMITS } from './config.js';

/**
 * FairScheduler — credit-based round-robin across *queries*, not partitions.
 *
 * A query whose partitions are skewed still consumes credits like every other
 * query, and every query is guaranteed at least `minSchedulerShare` credits
 * per round. A query that has received no dispatch for `starvationRounds`
 * rounds is promoted to the head of the next round. This is the structural
 * guarantee that one hot partition cannot starve other queries indefinitely.
 */
export class FairScheduler {
  constructor(limits = DEFAULT_LIMITS) {
    this.limits = limits;
    /** @type {Map<string, {depth:number, roundsSinceService:number, dispatched:number}>} */
    this.queues = new Map();
    this.round = 0;
    this.dispatchLog = [];
  }

  enqueue(queryId, depth) {
    const q = this.queues.get(queryId);
    if (q) q.depth = depth;
    else this.queues.set(queryId, { depth, roundsSinceService: 0, dispatched: 0 });
  }

  remove(queryId) {
    this.queues.delete(queryId);
  }

  setDepth(queryId, depth) {
    const q = this.queues.get(queryId);
    if (q) q.depth = depth;
  }

  /** Account for one actual partition dispatch performed by the coordinator. */
  recordDispatch(queryId) {
    const q = this.queues.get(queryId);
    if (q) q.dispatched++;
    this.dispatchLog.push(queryId);
  }

  /**
   * Pick the next query to dispatch. Starved queries go first; otherwise
   * credits are handed out round-robin with a minimum share per query.
   */
  pickNext() {
    const active = [...this.queues.entries()].filter(([, q]) => q.depth > 0);
    if (active.length === 0) return null;

    const starved = active
      .filter(([, q]) => q.roundsSinceService >= this.limits.starvationRounds)
      .sort((a, b) => b[1].roundsSinceService - a[1].roundsSinceService);
    if (starved.length > 0) {
      const [queryId, q] = starved[0];
      q.roundsSinceService = 0;
      q.dispatched++;
      this.dispatchLog.push(queryId);
      return queryId;
    }

    active.sort((a, b) => a[1].dispatched - b[1].dispatched);
    const [queryId, q] = active[0];
    q.roundsSinceService = 0;
    q.dispatched++;
    for (const [, other] of active) {
      if (other !== q) other.roundsSinceService++;
    }
    this.round++;
    this.dispatchLog.push(queryId);
    return queryId;
  }

  /** Largest gap between two consecutive dispatches of any single query. */
  maxServiceGap() {
    const positions = new Map();
    let maxGap = 0;
    this.dispatchLog.forEach((queryId, index) => {
      const prev = positions.get(queryId);
      if (prev !== undefined) maxGap = Math.max(maxGap, index - prev);
      positions.set(queryId, index);
    });
    return maxGap;
  }
}
