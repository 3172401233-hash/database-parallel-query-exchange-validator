import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FairScheduler } from '../src/scheduler.js';
import { buildScenario } from './helpers.js';

test('round-robin scheduler gives every query a bounded service gap', () => {
  const scheduler = new FairScheduler();
  scheduler.enqueue('hot', 1000);
  scheduler.enqueue('a', 20);
  scheduler.enqueue('b', 20);

  const sequence = [];
  for (let i = 0; i < 60; i++) {
    const queryId = scheduler.pickNext();
    sequence.push(queryId);
  }

  const counts = sequence.reduce((acc, id) => {
    acc[id] = (acc[id] ?? 0) + 1;
    return acc;
  }, {});
  // Even the hot query cannot consume the whole schedule.
  assert.ok(counts.hot < 40, `hot query over-served: ${counts.hot}`);
  assert.ok(counts.a >= 10);
  assert.ok(counts.b >= 10);
  // Maximum gap between services of any query stays bounded.
  assert.ok(scheduler.maxServiceGap() <= 6);
});

test('starved query is promoted after the starvation threshold', () => {
  const scheduler = new FairScheduler({ ...schedulerDefaults(), starvationRounds: 3 });
  scheduler.enqueue('hot', 100);
  scheduler.enqueue('victim', 1);

  // Manually advance the victim's starvation counter without serving it.
  for (let i = 0; i < 3; i++) {
    scheduler.pickNext();
    const victim = scheduler.queues.get('victim');
    victim.roundsSinceService = i + 1;
  }
  const next = scheduler.pickNext();
  assert.equal(next, 'victim', 'starved query must be promoted to the head');
});

test('finished queries leave the schedule and stop receiving credits', () => {
  const scheduler = new FairScheduler();
  scheduler.enqueue('a', 5);
  scheduler.enqueue('b', 5);
  scheduler.remove('a');
  for (let i = 0; i < 10; i++) {
    assert.equal(scheduler.pickNext(), 'b');
  }
  assert.equal(scheduler.queues.has('a'), false);
});

test('empty scheduler returns null instead of busy-looping', () => {
  const scheduler = new FairScheduler();
  assert.equal(scheduler.pickNext(), null);
});

test('coordinator records one fair-scheduler dispatch per partition attempt', async () => {
  const scenario = buildScenario({
    partitionCount: 6,
    faults: (plan) => {
      plan.restartCoordinatorAfterPartition(2);
      plan.crashOnPartition(4, 20);
    },
  });
  await scenario.coordinator.run();

  const totalAttempts = [...scenario.coordinator.attempts.values()]
    .reduce((sum, attempts) => sum + attempts, 0);
  // Every dispatch, including retries, went through the fair scheduler.
  const scheduler = scenario.coordinator.scheduler;
  assert.equal(scheduler.dispatchLog.length, totalAttempts);
  assert.equal(scheduler.queues.get(scenario.queryId).dispatched, totalAttempts);
  assert.ok(totalAttempts >= 7, 'restart and crash must add retry dispatches');
});

function schedulerDefaults() {
  return {
    maxBufferedBatches: 64,
    maxMergeRows: 1000,
    exchangeMemoryBytes: 1,
    maxSpillBytes: 1,
    maxWaitingWorkers: 4,
    minSchedulerShare: 1,
    starvationRounds: 4,
    recoveryBudgetMs: 10_000,
  };
}
