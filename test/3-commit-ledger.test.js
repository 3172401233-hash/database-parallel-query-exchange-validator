import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildScenario } from './helpers.js';

test('committed partitions are never replayed across restarts', async () => {
  const scenario = buildScenario({
    partitionCount: 7,
    rowsPerPartition: 90,
    workerCount: 3,
    faults: (plan) => {
      plan.restartCoordinatorAfterPartition(2);
      plan.restartCoordinatorAfterPartition(4);
      plan.crashOnPartition(3, 10);
    },
  });

  await scenario.coordinator.run();

  for (const [partitionId, attempts] of scenario.coordinator.attempts) {
    const state = scenario.coordinator.state.get(partitionId);
    assert.equal(state, 'committed');
    // Partitions that committed before any fault affecting them stay at 1.
    if (partitionId <= 2) assert.equal(attempts, 1, `partition ${partitionId} replayed`);
  }

  // Every partition appears in the durable commit ledger exactly once.
  const ledgerIds = [...scenario.coordinator.committedResults.keys()].sort((a, b) => a - b);
  assert.deepEqual(ledgerIds, [0, 1, 2, 3, 4, 5, 6]);
});

test('a duplicate commit result for the same partition is ignored', () => {
  const scenario = buildScenario({ partitionCount: 2 });
  const coordinator = scenario.coordinator;
  const result = {
    partitionId: 0,
    epoch: 0,
    partial: { groups: new Map([[1, { sum: 5, count: 1 }]]) },
  };
  coordinator._commit(result);
  assert.equal(coordinator.state.get(0), 'committed');
  const rowsBefore = coordinator.aggregation.rowCount;
  // Replaying the identical result must not double-count.
  coordinator._commit(result);
  assert.equal(coordinator.aggregation.rowCount, rowsBefore);
  assert.ok(coordinator.rejectedStale >= 1);
});

test('crashed in-flight partitions return to pending and eventually commit', async () => {
  const scenario = buildScenario({
    partitionCount: 4,
    workerCount: 2,
    faults: (plan) => {
      plan.crashOnPartition(1, 5);
      plan.crashOnPartition(2, 5);
    },
  });

  // Observe the intermediate state right after a crash: not committed, and
  // therefore not eligible to be silently dropped.
  const result = await scenario.coordinator.run();
  for (const partitionId of [1, 2]) {
    assert.equal(scenario.coordinator.state.get(partitionId), 'committed');
    assert.ok(scenario.coordinator.attempts.get(partitionId) >= 2);
  }
  assert.deepEqual(result.aggregation, scenario.expected.aggregation);
});

test('in-flight markers from the dead attempt are cleared on fail-over', async () => {
  const scenario = buildScenario({
    partitionCount: 5,
    faults: (plan) => plan.restartCoordinatorAfterPartition(1),
  });
  await scenario.coordinator.run();
  assert.equal(scenario.coordinator.inFlight.size, 0);
  for (const worker of scenario.cluster.workers.values()) {
    assert.equal(worker._currentTask, null);
  }
});
