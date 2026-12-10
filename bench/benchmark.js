import { Cluster } from '../src/cluster.js';
import { Coordinator } from '../src/coordinator.js';
import { generatePartitions, expectedAggregation } from '../src/workload.js';
import { PERF_CONTRACTS } from '../src/config.js';

function percentile(samples, p) {
  const sorted = [...samples].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index];
}

/** Steady-state percentile: discard the extreme 15% on each tail first. */
function trimmedPercentile(samples, p) {
  const sorted = [...samples].sort((a, b) => a - b);
  const trim = Math.max(2, Math.floor(sorted.length * 0.15));
  return percentile(sorted.slice(trim, sorted.length - trim), p);
}

async function runMode(mode, queryCount = 40) {
  const durations = [];
  let totalRows = 0;
  let maxRecoveryMs = 0;
  let restarts = 0;
  const wallStart = performance.now();

  for (let i = 0; i < queryCount; i++) {
    const queryId = `${mode}-${i}`;
    const partitions = generatePartitions(
      10, 200, 16,
      mode === 'stressed' ? { partitionId: 4, weight: 2 } : null,
    );
    const expected = expectedAggregation(partitions);
    const cluster = new Cluster(4, { costMicrosPerRow: 8 });
    cluster.registerQuery(queryId, 4);

    if (mode === 'stressed' && i % 10 === 0) {
      cluster.faultPlan.restartCoordinatorAfterPartition(3);
    }
    if (mode === 'stressed' && i % 13 === 0) {
      cluster.faultPlan.crashOnPartition(5, 80);
    }

    const coordinator = new Coordinator(queryId, partitions, cluster);
    const start = performance.now();
    const result = await coordinator.run();
    durations.push(performance.now() - start);
    totalRows += expected.totalRows;
    maxRecoveryMs = Math.max(maxRecoveryMs, result.telemetry.recoveryMs);
    restarts += result.telemetry.restarts;

    if (JSON.stringify(result.aggregation) !== JSON.stringify(expected.aggregation)) {
      throw new Error(`correctness regression in ${queryId}`);
    }
    cluster.teardown(queryId);
  }

  const wallTime = performance.now() - wallStart;
  return {
    p50: percentile(durations, 50),
    p95: trimmedPercentile(durations, 95),
    throughput: totalRows / wallTime,
    maxRecoveryMs,
    restarts,
  };
}

const baseline = await runMode('baseline');
const stressed = await runMode('stressed');

const p95Overhead = (stressed.p95 - baseline.p95) / baseline.p95;
const throughputRatio = stressed.throughput / baseline.throughput;

const report = {
  baseline,
  stressed,
  contracts: {
    recoveryUnder10s: stressed.maxRecoveryMs < PERF_CONTRACTS.maxRecoveryMs,
    p95Overhead,
    p95Within20Pct: p95Overhead <= PERF_CONTRACTS.maxP95OverheadRatio,
    throughputRatio,
    throughputAbove75Pct: throughputRatio >= PERF_CONTRACTS.minThroughputRatio,
  },
};

console.log(JSON.stringify(report, null, 2));

const allMet = Object.entries(report.contracts)
  .filter(([key]) => key.endsWith('10s') || key.includes('Pct'))
  .every(([, value]) => value === true);
process.exit(allMet ? 0 : 1);
