import { Cluster } from './cluster.js';
import { Coordinator } from './coordinator.js';
import { DEFAULT_LIMITS } from './config.js';

/**
 * QueryEngine — convenience façade used by tests and the benchmark. It wires
 * a cluster, fault plan and coordinator together for one query.
 */
export class QueryEngine {
  constructor(partitions, options = {}) {
    this.limits = { ...DEFAULT_LIMITS, ...(options.limits ?? {}) };
    this.workerCount = options.workerCount ?? 4;
    this.concurrency = options.concurrency ?? this.workerCount;
    this.queryId = options.queryId ?? 'q1';
    this.cluster = new Cluster(this.workerCount, this.limits);
    this.cluster.registerQuery(this.queryId, this.concurrency);
    this.partitions = partitions;
    if (options.faults) options.faults(this.cluster.faultPlan);
    this.coordinator = new Coordinator(this.queryId, partitions, this.cluster, this.limits);
  }

  async run() {
    return this.coordinator.run();
  }

  /**
   * Tear the query down after callers have finished inspecting channels and
   * spill storage. Returns leak diagnostics so tests can assert zero leaks.
   */
  close() {
    return this.cluster.teardown(this.queryId);
  }
}
