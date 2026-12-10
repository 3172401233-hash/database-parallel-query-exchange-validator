/**
 * Deterministic workload generation + correctness oracle.
 *
 * Rows carry globally unique ids so duplicate/missing rows are detectable
 * directly. The oracle computes the exact expected aggregation independently
 * of the execution engine, giving tests a ground truth.
 */

export function makeRow(id, key, value) {
  return { id, key, value, bytes: 32 };
}

/**
 * @param {number} partitionCount
 * @param {number} rowsPerPartition
 * @param {number} keyCardinality   aggregation groups
 * @param {object} [skew]           { partitionId, weight } hot-partition hint
 */
export function generatePartitions(partitionCount, rowsPerPartition, keyCardinality, skew = null) {
  const partitions = [];
  let rowId = 0;
  for (let partitionId = 0; partitionId < partitionCount; partitionId++) {
    const rows = [];
    const count =
      skew && skew.partitionId === partitionId
        ? Math.floor(rowsPerPartition * skew.weight)
        : rowsPerPartition;
    for (let i = 0; i < count; i++) {
      const key = rowId % keyCardinality;
      // Deterministic pseudo-value in [1, 100].
      const value = ((rowId * 37 + 11) % 100) + 1;
      rows.push(makeRow(rowId, key, value));
      rowId++;
    }
    partitions.push({ id: partitionId, rows });
  }
  return partitions;
}

/** Ground-truth aggregation over the full original partition set. */
export function expectedAggregation(partitions) {
  const groups = new Map();
  const allRowIds = [];
  for (const partition of partitions) {
    for (const row of partition.rows) {
      allRowIds.push(row.id);
      const existing = groups.get(row.key);
      if (existing) {
        existing.sum += row.value;
        existing.count += 1;
      } else {
        groups.set(row.key, { sum: row.value, count: 1 });
      }
    }
  }
  const aggregation = [...groups.entries()]
    .map(([key, agg]) => ({ key, sum: agg.sum, count: agg.count }))
    .sort((a, b) => a.key - b.key);
  return {
    aggregation,
    rowIds: allRowIds.sort((a, b) => a - b),
    totalRows: allRowIds.length,
  };
}

