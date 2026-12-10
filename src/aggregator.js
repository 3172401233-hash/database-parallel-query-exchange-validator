import { DEFAULT_LIMITS } from './config.js';

/**
 * AggregationState — the merge-side hash table for one (query, attempt).
 * The whole table is bound to exactly one epoch: on attempt restart the
 * coordinator constructs a fresh instance, so partial aggregates produced by
 * a dead attempt can never contaminate the new result.
 */
export class AggregationState {
  constructor(queryId, epoch, limits = DEFAULT_LIMITS) {
    this.queryId = queryId;
    this.epoch = epoch;
    this.limits = limits;
    /** @type {Map<number, {sum:number, count:number}>} */
    this.groups = new Map();
    this.staleRejected = 0;
    this.mergedPartials = 0;
  }

  get rowCount() {
    return this.groups.size;
  }

  /**
   * Merge a worker's partial aggregation. Every partial is fenced by epoch.
   * @returns {'accepted'|'stale'|'overflow'}
   */
  applyPartial(partial, epoch) {
    if (epoch !== this.epoch) {
      this.staleRejected++;
      return 'stale';
    }
    for (const [key, agg] of partial.groups) {
      if (!this.groups.has(key) && this.groups.size >= this.limits.maxMergeRows) {
        return 'overflow';
      }
      const existing = this.groups.get(key);
      if (existing) {
        existing.sum += agg.sum;
        existing.count += agg.count;
      } else {
        this.groups.set(key, { sum: agg.sum, count: agg.count });
      }
    }
    this.mergedPartials++;
    return 'accepted';
  }

  finalize() {
    return [...this.groups.entries()]
      .map(([key, agg]) => ({ key, sum: agg.sum, count: agg.count }))
      .sort((a, b) => a.key - b.key);
  }
}

/**
 * Mutable partial aggregate built by a worker while scanning a partition.
 */
export class PartialAggregate {
  constructor(epoch) {
    this.epoch = epoch;
    this.groups = new Map();
  }

  addRow(row) {
    const existing = this.groups.get(row.key);
    if (existing) {
      existing.sum += row.value;
      existing.count += 1;
    } else {
      this.groups.set(row.key, { sum: row.value, count: 1 });
    }
  }
}
