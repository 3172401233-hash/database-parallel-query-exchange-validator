import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildScenario } from './helpers.js';
import { Worker, ExchangeRef } from '../src/worker.js';
import { ExchangeChannel } from '../src/exchange.js';
import { MemoryPool } from '../src/resources.js';

test('cancelled worker releases every exchange reference and reservation', () => {
  const channel = new ExchangeChannel('q1');
  const pool = new MemoryPool(10_000);
  const worker = new Worker(7, { faultPlan: { workerCrashesAt: () => false } }, null, channel.limits);
  worker.register('q1', 0, channel, pool);
  worker.exchangeRef.retain();
  pool.reserve('e0:7:0:0', 2000, 0);
  worker.heldReservations.add('e0:7:0:0');

  assert.equal(worker.holdsExchangeRefs(), true);
  worker.cancel();

  assert.equal(worker.holdsExchangeRefs(), false);
  assert.equal(worker.exchangeRef, null);
  assert.equal(worker.heldReservations.size, 0);
  assert.equal(pool.usedBytes, 0);
  assert.equal(pool.hasLeaks(), false);
  assert.equal(worker.queryId, null);
});

test('reference count cannot be used after release', () => {
  const ref = new ExchangeRef(new ExchangeChannel('q1'));
  ref.release();
  assert.equal(ref.released, true);
  assert.throws(() => ref.retain(), /use after release/);
  assert.equal(ref.releaseAll(), 0);
});

test('coordinator fail-over reclaims all old-epoch memory so other queries proceed', async () => {
  // Two queries share a cluster-level worker pool. Query A is aborted by a
  // coordinator restart while holding reservations; query B must not be
  // blocked by A's stale memory afterwards.
  const scenarioA = buildScenario({
    queryId: 'qA',
    partitionCount: 4,
    rowsPerPartition: 100,
    workerCount: 4,
    faults: (plan) => plan.restartCoordinatorAfterPartition(1),
  });
  await scenarioA.coordinator.run();

  const poolA = scenarioA.cluster.memoryPools.get('qA');
  // The old epoch's reservations were reclaimed during fail-over.
  assert.equal(poolA.epochBytes(0), 0);
  // No reference may outlive the query once it is torn down.
  scenarioA.cluster.teardown('qA');
  for (const worker of scenarioA.cluster.workers.values()) {
    assert.equal(worker.holdsExchangeRefs(), false);
  }

  // Query B on the same cluster starts without any head-of-line blocking.
  const { Coordinator } = await import('../src/coordinator.js');
  const { generatePartitions, expectedAggregation } = await import('../src/workload.js');
  const partitionsB = generatePartitions(4, 80, 8);
  const expectedB = expectedAggregation(partitionsB);
  scenarioA.cluster.registerQuery('qB', 4);
  const coordinatorB = new Coordinator('qB', partitionsB, scenarioA.cluster, scenarioA.limits);
  const resultB = await coordinatorB.run();
  assert.deepEqual(resultB.aggregation, expectedB.aggregation);

  const teardownB = scenarioA.cluster.teardown('qB');
  assert.equal(teardownB.leakedBytes, 0);
  assert.equal(scenarioA.cluster.memoryPools.size, 0);
});

test('no worker holds exchange references after full teardown', async () => {
  const scenario = buildScenario({
    partitionCount: 3,
    faults: (plan) => plan.crashOnPartition(1, 10),
  });
  await scenario.coordinator.run();
  scenario.cluster.teardown(scenario.queryId);
  for (const worker of scenario.cluster.workers.values()) {
    assert.equal(worker.holdsExchangeRefs(), false);
    assert.equal(worker.heldReservations.size, 0);
  }
});
