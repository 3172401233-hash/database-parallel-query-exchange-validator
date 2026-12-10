import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildScenario } from './helpers.js';
import { PERF_CONTRACTS } from '../src/config.js';

test('coordinator recovery completes well inside the 10s budget', async () => {
  const scenario = buildScenario({
    partitionCount: 10,
    rowsPerPartition: 400,
    workerCount: 4,
    faults: (plan) => {
      plan.restartCoordinatorAfterPartition(2);
      plan.restartCoordinatorAfterPartition(5);
      plan.restartCoordinatorAfterPartition(8);
      plan.crashOnPartition(4, 30);
      plan.crashOnPartition(7, 80);
    },
  });

  const started = performance.now();
  const result = await scenario.coordinator.run();
  const wallTime = performance.now() - started;

  assert.equal(result.telemetry.restarts, 3);
  assert.ok(result.telemetry.recoveryMs > 0, 'recovery work must be measured');
  assert.ok(
    result.telemetry.recoveryMs < PERF_CONTRACTS.maxRecoveryMs,
    `recovery ${result.telemetry.recoveryMs}ms must be < 10s`,
  );
  // Whole chaotic run including retries also finishes inside the budget.
  assert.ok(wallTime < PERF_CONTRACTS.maxRecoveryMs);
  assert.deepEqual(result.aggregation, scenario.expected.aggregation);
});

test('each restart produces a strictly newer epoch and invalidates old state', async () => {
  const scenario = buildScenario({
    faults: (plan) => {
      plan.restartCoordinatorAfterPartition(0);
      plan.restartCoordinatorAfterPartition(1);
    },
  });
  const epochsSeen = [];
  const channel0 = scenario.cluster.channel('q1');
  await scenario.coordinator.run();

  assert.equal(scenario.coordinator.epoch, 2);
  // Channels were replaced: the original epoch-0 channel object is detached.
  assert.notEqual(scenario.cluster.channel('q1'), channel0);
  // The live aggregation table belongs to the final epoch only.
  assert.equal(scenario.coordinator.aggregation.epoch, 2);
  assert.equal(scenario.coordinator.aggregation.staleRejected, 0);
});

test('recovery re-queues only unfinished partitions and keeps committed ones', async () => {
  const scenario = buildScenario({
    partitionCount: 5,
    faults: (plan) => plan.restartCoordinatorAfterPartition(2),
  });
  await scenario.coordinator.run();

  // Partitions committed before fail-over keep their single attempt; the
  // rest were re-queued and retried under the new generation.
  assert.equal(scenario.coordinator.restartCount, 1);
  for (const [partitionId, attempts] of scenario.coordinator.attempts) {
    if (partitionId <= 2) {
      assert.equal(attempts, 1, `committed partition ${partitionId} was replayed`);
    } else {
      assert.ok(attempts >= 1, `partition ${partitionId} must eventually run`);
    }
  }
  assert.equal(scenario.coordinator.committedResults.size, 5);
  assert.deepEqual(
    [...scenario.coordinator.state.values()].every((state) => state === 'committed'),
    true,
  );
});
