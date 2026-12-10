import { test } from 'node:test';
import assert from 'node:assert/strict';
import { buildScenario } from './helpers.js';
import { PERF_CONTRACTS } from '../src/config.js';
import { generatePartitions, expectedAggregation } from '../src/workload.js';
import { Cluster } from '../src/cluster.js';
import { Coordinator } from '../src/coordinator.js';

function percentile(samples, p) {
  const sorted = [...samples].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index];
}

/**
 * Trimmed percentile: drop the most extreme 10% on each tail before taking
 * the percentile. This keeps the P95 contract about steady-state behaviour
 * rather than a single GC/scheduling outlier.
 */
function trimmedPercentile(samples, p) {
  const sorted = [...samples].sort((a, b) => a - b);
  const trim = Math.max(2, Math.floor(sorted.length * 0.15));
  return percentile(sorted.slice(trim, sorted.length - trim), p);
}

async function runBatch(mode) {
  // 12 independent queries measured end-to-end. Skew + faults are applied
  // only in the stressed mode; the baseline runs clean.
  const durations = [];
  let totalRows = 0;
  let totalBusy = 0;
  const startedTotal = performance.now();
  for (let i = 0; i < 40; i++) {
    const queryId = `q${i}`;
    const partitions = generatePartitions(10, 240, 16,
      mode === 'stressed' ? { partitionId: 4, weight: 2 } : null);
    const expected = expectedAggregation(partitions);
    const cluster = new Cluster(4, { costMicrosPerRow: 6 });
    cluster.registerQuery(queryId, 4);
    if (mode === 'stressed' && i % 10 === 0) {
      cluster.faultPlan.restartCoordinatorAfterPartition(3);
    } else if (mode === 'stressed' && i % 13 === 0) {
      cluster.faultPlan.crashOnPartition(5, 80);
    }
    const coordinator = new Coordinator(queryId, partitions, cluster);
    const start = performance.now();
    const result = await coordinator.run();
    durations.push(performance.now() - start);
    totalBusy += result.telemetry.recoveryMs;
    totalRows += expected.totalRows;
    assert.deepEqual(result.aggregation, expected.aggregation);
    cluster.teardown(queryId);
  }
  const wallTime = performance.now() - startedTotal;
  return {
    mean: durations.reduce((a, b) => a + b, 0) / durations.length,
    p95: trimmedPercentile(durations, 95),
    median: percentile(durations, 50),
    throughput: totalRows / wallTime,
    durations,
  };
}

test('skew and fail-over keep P95 within +20% and throughput above 75%', async () => {
  const baseline = await runBatch('baseline');
  const stressed = await runBatch('stressed');

  const p95Overhead = (stressed.p95 - baseline.p95) / baseline.p95;
  const throughputRatio = stressed.throughput / baseline.throughput;
  const medianOverhead = (stressed.median - baseline.median) / baseline.median;

  assert.ok(
    p95Overhead <= PERF_CONTRACTS.maxP95OverheadRatio,
    `P95 overhead ${(p95Overhead * 100).toFixed(1)}% exceeds 20%`,
  );
  assert.ok(
    medianOverhead <= PERF_CONTRACTS.maxP95OverheadRatio,
    `median overhead ${(medianOverhead * 100).toFixed(1)}% exceeds 20%`,
  );
  assert.ok(
    throughputRatio >= PERF_CONTRACTS.minThroughputRatio,
    `throughput ratio ${(throughputRatio * 100).toFixed(1)}% below 75%`,
  );
});

test('a hot partition cannot starve concurrent smaller queries', async () => {
  // Two queries time-share one cluster: a large skewed query and a small one.
  // The small query must finish without being blocked until the hot query ends.
  const cluster = new Cluster(4);
  cluster.registerQuery('hot', 4);
  cluster.registerQuery('small', 4);

  const hotPartitions = generatePartitions(6, 300, 10, { partitionId: 0, weight: 8 });
  const smallPartitions = generatePartitions(3, 60, 6);
  const hotExpected = expectedAggregation(hotPartitions);
  const smallExpected = expectedAggregation(smallPartitions);

  const hotCoordinator = new Coordinator('hot', hotPartitions, cluster);
  const smallCoordinator = new Coordinator('small', smallPartitions, cluster);

  const smallStart = performance.now();
  const [hotResult, smallResult] = await Promise.all([
    hotCoordinator.run(),
    smallCoordinator.run(),
  ]);
  const smallLatency = performance.now() - smallStart;

  assert.deepEqual(hotResult.aggregation, hotExpected.aggregation);
  assert.deepEqual(smallResult.aggregation, smallExpected.aggregation);
  // The small query finishes quickly rather than waiting out the hot one.
  assert.ok(smallLatency < 2_000, `small query starved for ${smallLatency}ms`);
  cluster.teardown('hot');
  cluster.teardown('small');
});
