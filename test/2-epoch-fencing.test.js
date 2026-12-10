import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildScenario } from './helpers.js';
import { ExchangeChannel } from '../src/exchange.js';
import { AggregationState, PartialAggregate } from '../src/aggregator.js';
import { SpillStore } from '../src/resources.js';

test('only one active epoch exists per query at any time', async () => {
  const scenario = buildScenario({
    faults: (plan) => {
      plan.restartCoordinatorAfterPartition(2);
      plan.restartCoordinatorAfterPartition(5);
    },
  });

  const seenEpochs = [];
  const origBump = scenario.cluster.bumpEpoch.bind(scenario.cluster);
  scenario.cluster.bumpEpoch = (queryId) => {
    const next = origBump(queryId);
    seenEpochs.push(next);
    return next;
  };

  await scenario.coordinator.run();
  assert.deepEqual(seenEpochs, [1, 2]);
  // Monotonic, strictly increasing generations.
  assert.equal(scenario.coordinator.epoch, 2);
});

test('exchange rejects batches stamped with a stale epoch', () => {
  const channel = new ExchangeChannel('q1');
  assert.equal(channel.push({ epoch: 0, partitionId: 0, seq: 0, rows: [] }, 1), 'stale');
  assert.equal(channel.push({ epoch: 1, partitionId: 0, seq: 0, rows: [{ id: 1 }] }, 1), 'accepted');
  channel.close(1);
  assert.equal(channel.push({ epoch: 1, partitionId: 1, seq: 0, rows: [] }, 2), 'stale');
  assert.ok(channel.staleRejected >= 2);
});

test('aggregator refuses partial state from a different generation', () => {
  const agg = new AggregationState('q1', 2);
  const stalePartial = new PartialAggregate(1);
  stalePartial.addRow({ id: 0, key: 1, value: 10 });
  assert.equal(agg.applyPartial(stalePartial, 1), 'stale');
  assert.equal(agg.rowCount, 0);

  const goodPartial = new PartialAggregate(2);
  goodPartial.addRow({ id: 1, key: 1, value: 5 });
  assert.equal(agg.applyPartial(goodPartial, 2), 'accepted');
  assert.equal(agg.rowCount, 1);
});

test('spill files are generation-bound and stale reads throw', () => {
  const store = new SpillStore(1_000_000);
  const fileId = store.write('q1', 1, 0, [{ id: 0 }], 64);
  assert.ok(fileId);
  assert.throws(() => store.read(fileId, 2), /stale spill read rejected/);
  assert.equal(store.rejectedReads, 1);
  assert.doesNotThrow(() => store.read(fileId, 1));

  // After epoch 1 is aborted, its files must be gone.
  const removed = store.deleteEpoch('q1', 1);
  assert.equal(removed, 1);
  assert.equal(store.queryBytes('q1'), 0);
  assert.throws(() => store.read(fileId, 1), /unknown spill file/);
});

test('zombie worker traffic after restart is fenced by the new coordinator', async () => {
  const scenario = buildScenario({
    partitionCount: 4,
    faults: (plan) => plan.restartCoordinatorAfterPartition(1),
  });
  const result = await scenario.coordinator.run();
  assert.equal(result.epoch, 1);
  // The old channel was discarded; its stale batches cannot survive into
  // the new generation.
  const channel = scenario.cluster.channel(scenario.queryId);
  for (const batch of channel.batches) {
    assert.equal(batch.epoch, result.epoch);
  }
});
