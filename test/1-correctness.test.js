import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildScenario, arraysEqual, findDuplicates, missingIds } from './helpers.js';

test('chaotic interleaved restarts produce an exact, duplicate-free result', async () => {
  const scenario = buildScenario({
    partitionCount: 8,
    rowsPerPartition: 250,
    workerCount: 4,
    faults: (plan) => {
      // Coordinator restarts straddle worker crashes, including a worker
      // crashing mid-partition before it can commit.
      plan.restartCoordinatorAfterPartition(1);
      plan.restartCoordinatorAfterPartition(4);
      plan.crashOnPartition(2, 73);
      plan.crashOnPartition(5, 11);
      plan.crashOnPartition(6, 140);
    },
  });

  const result = await scenario.coordinator.run();

  // 1. Every partition committed exactly once; nothing silently skipped.
  assert.deepEqual(
    result.committedPartitionIds,
    scenario.partitions.map((p) => p.id),
    'all partitions must commit exactly once',
  );
  for (const state of scenario.coordinator.state.values()) {
    assert.equal(state, 'committed');
  }

  // 2. Final aggregation matches the independent oracle exactly.
  assert.deepEqual(result.aggregation, scenario.expected.aggregation,
    'aggregation must equal the ground-truth oracle');

  // 3. The delivery ledger contains every row id exactly once, across all
  //    epochs and including rows recovered from spill files.
  const delivered = [...scenario.coordinator.deliveredRowIds].sort((a, b) => a - b);
  assert.deepEqual(findDuplicates(delivered), [], 'no duplicate rows allowed');
  assert.deepEqual(missingIds(scenario.expected.rowIds, delivered), [],
    'no missing rows allowed');
  assert.ok(arraysEqual(delivered, scenario.expected.rowIds));
  assert.equal(delivered.length, scenario.expected.totalRows);
});

test('a worker crash alone retries only the unfinished partition', async () => {
  const scenario = buildScenario({
    partitionCount: 5,
    rowsPerPartition: 120,
    workerCount: 3,
    faults: (plan) => plan.crashOnPartition(3, 40),
  });
  const result = await scenario.coordinator.run();

  assert.deepEqual(result.aggregation, scenario.expected.aggregation);
  // Partition 3 needed two attempts; committed partitions were never replayed.
  assert.equal(scenario.coordinator.attempts.get(3), 2);
  for (const [partitionId, attempts] of scenario.coordinator.attempts) {
    if (partitionId !== 3) assert.equal(attempts, 1);
  }
});

test('multiple sequential coordinator restarts preserve the committed ledger', async () => {
  const scenario = buildScenario({
    partitionCount: 6,
    rowsPerPartition: 100,
    workerCount: 3,
    faults: (plan) => {
      plan.restartCoordinatorAfterPartition(0);
      plan.restartCoordinatorAfterPartition(1);
      plan.restartCoordinatorAfterPartition(2);
      plan.crashOnPartition(4, 25);
    },
  });
  const result = await scenario.coordinator.run();
  assert.equal(result.telemetry.restarts, 3);
  assert.deepEqual(result.aggregation, scenario.expected.aggregation);
  assert.equal(result.committedPartitionIds.length, 6);
});
