import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildScenario } from './helpers.js';
import { ExchangeChannel, BoundedWaitGroup } from '../src/exchange.js';
import { MemoryPool, SpillStore } from '../src/resources.js';
import { AggregationState, PartialAggregate } from '../src/aggregator.js';

test('exchange batch count never exceeds the configured bound', () => {
  const channel = new ExchangeChannel('q1');
  const limit = channel.limits.maxBufferedBatches;
  let accepted = 0;
  let full = 0;
  for (let seq = 0; seq < limit * 3; seq++) {
    const outcome = channel.push({ epoch: 0, partitionId: 0, seq, rows: [] }, 0);
    if (outcome === 'accepted') accepted++;
    if (outcome === 'full') full++;
  }
  assert.equal(channel.buffered, limit);
  assert.equal(accepted, limit);
  assert.ok(full > 0);
  assert.ok(channel.maxBufferedObserved <= limit);
});

test('waiting worker group has a hard cap and signals backpressure', async () => {
  const group = new BoundedWaitGroup(4);
  for (let i = 0; i < 4; i++) {
    assert.equal(await group.park(() => {}), true);
  }
  assert.equal(await group.park(() => {}), false);
  assert.equal(group.size, 4);
  assert.equal(group.maxObserved, 4);
  group.releaseAll('go');
  assert.equal(group.size, 0);
});

test('memory pool rejects over-limit reservations and reclaims by epoch', () => {
  const pool = new MemoryPool(1000);
  assert.equal(pool.reserve('e0:a', 600, 0), true);
  assert.equal(pool.reserve('e0:b', 500, 0), false);
  assert.equal(pool.reserve('e1:a', 400, 1), true);
  assert.equal(pool.usedBytes, 1000);

  const reclaimed = pool.reclaimEpoch(0);
  assert.equal(reclaimed, 600);
  assert.equal(pool.usedBytes, 400);
  assert.equal(pool.epochBytes(0), 0);
  pool.reclaimEpoch(1);
  assert.equal(pool.hasLeaks(), false);
});

test('spill quota is enforced per query', () => {
  const store = new SpillStore(1000);
  assert.ok(store.write('q1', 0, 0, [], 600));
  assert.ok(store.write('q1', 0, 1, [], 400));
  assert.equal(store.write('q1', 0, 2, [], 1), null);
  // Other queries have independent quotas.
  assert.ok(store.write('q2', 0, 0, [], 900));
});

test('merge-side aggregation enforces its row bound', () => {
  const agg = new AggregationState('q1', 0, { maxMergeRows: 3 });
  let key = 0;
  const add = () => {
    const partial = new PartialAggregate(0);
    partial.addRow({ id: key, key, value: 1 });
    key++;
    return agg.applyPartial(partial, 0);
  };
  assert.equal(add(), 'accepted');
  assert.equal(add(), 'accepted');
  assert.equal(add(), 'accepted');
  assert.equal(add(), 'overflow');
  assert.equal(agg.rowCount, 3);
});

test('end-to-end run stays within every runtime bound under skew', async () => {
  const scenario = buildScenario({
    partitionCount: 8,
    rowsPerPartition: 300,
    keyCardinality: 16,
    workerCount: 4,
    skew: { partitionId: 2, weight: 6 },
    limits: {
      maxBufferedBatches: 16,
      exchangeMemoryBytes: 4 * 1024,
      maxSpillBytes: 256 * 1024,
      maxMergeRows: 10_000,
    },
    faults: (plan) => {
      plan.crashOnPartition(2, 50);
      plan.restartCoordinatorAfterPartition(3);
    },
  });

  const result = await scenario.coordinator.run();
  const channel = scenario.cluster.channel(scenario.queryId);
  const pool = scenario.cluster.memoryPools.get(scenario.queryId);

  assert.ok(channel.maxBufferedObserved <= scenario.limits.maxBufferedBatches);
  assert.ok(pool.highWaterBytes <= scenario.limits.exchangeMemoryBytes);
  assert.ok(scenario.cluster.spillStore.queryBytes(scenario.queryId)
    <= scenario.limits.maxSpillBytes);
  assert.ok(scenario.cluster.maxWaitingObserved <= scenario.limits.maxWaitingWorkers);
  assert.ok(result.aggregation.length <= scenario.limits.maxMergeRows);
  assert.deepEqual(result.aggregation, scenario.expected.aggregation);
});
