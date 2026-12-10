import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildScenario } from './helpers.js';

test('spill files are written under pressure and reclaimed on fail-over', async () => {
  const scenario = buildScenario({
    partitionCount: 6,
    rowsPerPartition: 400,
    workerCount: 2,
    limits: {
      // Tiny memory and batch budgets force most output onto spill files.
      exchangeMemoryBytes: 2 * 1024,
      maxBufferedBatches: 4,
      maxSpillBytes: 512 * 1024,
    },
    faults: (plan) => {
      plan.restartCoordinatorAfterPartition(2);
      plan.crashOnPartition(4, 30);
    },
  });

  const result = await scenario.coordinator.run();
  const store = scenario.cluster.spillStore;

  // The stressed run genuinely exercised spill, not just in-memory batching.
  assert.ok(store.files.size > 0, 'tight memory/batch limits must force spill');
  assert.ok(result.telemetry.spillBytes > 0);

  // Every surviving spill file belongs to the final epoch.
  for (const fileId of store.filesForEpoch(scenario.queryId, result.epoch)) {
    assert.ok(fileId.includes(`/e${result.epoch}/`));
  }
  // No spill from the aborted epoch 0 can remain.
  assert.deepEqual(store.filesForEpoch(scenario.queryId, 0), []);

  // A reader presenting the wrong generation is refused.
  for (const fileId of store.filesForEpoch(scenario.queryId, result.epoch)) {
    assert.throws(() => store.read(fileId, result.epoch + 1), /stale spill read rejected/);
  }

  assert.deepEqual(result.aggregation, scenario.expected.aggregation);

  // Teardown must remove every generation's spill and free all memory.
  const teardown = scenario.cluster.teardown(scenario.queryId);
  assert.equal(teardown.leakedBytes, 0);
  assert.equal(store.files.size, 0);
  assert.equal(store.queryBytes(scenario.queryId), 0);
});

test('spill quota breach is surfaced rather than silently ignored', async () => {
  const scenario = buildScenario({
    partitionCount: 4,
    rowsPerPartition: 500,
    workerCount: 2,
    limits: {
      exchangeMemoryBytes: 1024,
      maxBufferedBatches: 2,
      maxSpillBytes: 2048,
    },
  });
  await assert.rejects(
    () => scenario.coordinator.run(),
    /spill quota exceeded/,
  );
});
