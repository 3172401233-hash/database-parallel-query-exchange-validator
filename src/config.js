/**
 * Hard, real resource limits for the exchange layer. Every bound here is
 * enforced at runtime and asserted by the test-suite — none of them are
 * advisory constants.
 */
export const DEFAULT_LIMITS = Object.freeze({
  // Maximum number of unconsumed exchange batches buffered per query.
  maxBufferedBatches: 64,
  // Maximum rows a single in-flight result-merge table may hold.
  maxMergeRows: 100_000,
  // Bytes of in-memory exchange data allowed before a worker must spill.
  exchangeMemoryBytes: 32 * 1024 * 1024,
  // Total bytes that may reside in spill files for a single query.
  maxSpillBytes: 128 * 1024 * 1024,
  // Maximum workers simultaneously parked waiting on a full queue / memory.
  maxWaitingWorkers: 32,
  // Per-query minimum scheduling share (credits per round) so a hot
  // partition can never starve every other query indefinitely.
  minSchedulerShare: 1,
  // Scheduler rounds after which a starved query is promoted to the head.
  starvationRounds: 4,
  // Wall-clock budget for full coordinator fail-over recovery.
  recoveryBudgetMs: 10_000,
  // Simulated CPU cost per row in microseconds; 0 disables it.
  costMicrosPerRow: 0,
});

/**
 * Performance contracts captured from the task statement.
 */
export const PERF_CONTRACTS = Object.freeze({
  maxRecoveryMs: 10_000,
  maxP95OverheadRatio: 0.2,
  minThroughputRatio: 0.75,
});
