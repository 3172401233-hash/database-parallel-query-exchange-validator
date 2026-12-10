import { Cluster } from '../src/cluster.js';
import { Coordinator } from '../src/coordinator.js';
import { generatePartitions, expectedAggregation } from '../src/workload.js';
import { DEFAULT_LIMITS } from '../src/config.js';

export function buildScenario(options = {}) {
  const {
    partitionCount = 8,
    rowsPerPartition = 200,
    keyCardinality = 10,
    skew = null,
    workerCount = 4,
    concurrency = workerCount,
    queryId = 'q1',
    faults = null,
    limits = {},
  } = options;

  const partitions = generatePartitions(partitionCount, rowsPerPartition, keyCardinality, skew);
  const expected = expectedAggregation(partitions);
  const mergedLimits = { ...DEFAULT_LIMITS, ...limits };
  const cluster = new Cluster(workerCount, mergedLimits);
  cluster.registerQuery(queryId, concurrency);
  if (faults) faults(cluster.faultPlan);
  const coordinator = new Coordinator(queryId, partitions, cluster, mergedLimits);
  return { partitions, expected, cluster, coordinator, limits: mergedLimits, queryId };
}

export function arraysEqual(a, b) {
  return a.length === b.length && a.every((value, index) => value === b[index]);
}

export function findDuplicates(ids) {
  const seen = new Set();
  const duplicates = new Set();
  for (const id of ids) {
    if (seen.has(id)) duplicates.add(id);
    seen.add(id);
  }
  return [...duplicates];
}

export function missingIds(expectedIds, deliveredIds) {
  const delivered = new Set(deliveredIds);
  return expectedIds.filter((id) => !delivered.has(id));
}
