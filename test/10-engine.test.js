import { test } from 'node:test';
import assert from 'node:assert/strict';
import { QueryEngine } from '../src/engine.js';
import { generatePartitions, expectedAggregation } from '../src/workload.js';

test('QueryEngine façade runs a chaotic query and tears down without leaks', async () => {
  const partitions = generatePartitions(7, 180, 12);
  const expected = expectedAggregation(partitions);

  const engine = new QueryEngine(partitions, {
    workerCount: 3,
    concurrency: 3,
    faults: (plan) => {
      plan.restartCoordinatorAfterPartition(2);
      plan.crashOnPartition(5, 33);
    },
  });

  const result = await engine.run();
  assert.deepEqual(result.aggregation, expected.aggregation);
  assert.equal(result.committedPartitionIds.length, partitions.length);
  assert.ok(result.telemetry.restarts >= 1);

  const teardown = engine.close();
  assert.equal(teardown.leakedBytes, 0);
  assert.equal(engine.cluster.memoryPools.size, 0);
  assert.equal(engine.cluster.channels.size, 0);
});
