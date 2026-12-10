/**
 * FaultPlan — declarative, deterministic fault injection.
 *
 * Faults are expressed as predicates over (worker, partition, row) so a test
 * can reproduce a chaotic restart sequence exactly. Coordinator restarts are
 * scheduled by partition boundary; worker crashes can happen mid-partition.
 */
export class FaultPlan {
  constructor() {
    /** @type {Array<(ctx:object)=>boolean>} */
    this.workerCrashRules = [];
    /** partition ids after whose first *attempt* the coordinator restarts */
    this.coordinatorRestartAfter = new Set();
    this.coordinatorRestartsRemaining = new Map();
    /** worker ids that crash at least once and must reconnect */
    this.deadWorkers = new Set();
    this.firedWorkerCrashes = new Set();
    this.firedCoordinatorRestarts = 0;
  }

  /**
   * Crash whatever worker is executing `partitionId` at row `atRowId`.
   * An optional workerId constrains the fault to a specific worker, which is
   * mainly useful for deterministic test setups.
   */
  crashWorkerOnce(workerId, partitionId, atRowId = 0) {
    this.workerCrashRules.push((ctx) => {
      const key = `${workerId}:${partitionId}`;
      if (
        (workerId === null || ctx.workerId === workerId) &&
        ctx.partitionId === partitionId &&
        ctx.rowId >= atRowId &&
        !this.firedWorkerCrashes.has(key)
      ) {
        this.firedWorkerCrashes.add(key);
        this.deadWorkers.add(workerId);
        return true;
      }
      return false;
    });
    return this;
  }

  crashOnPartition(partitionId, atRowId = 0) {
    return this.crashWorkerOnce(null, partitionId, atRowId);
  }

  restartCoordinatorAfterPartition(partitionId, times = 1) {
    this.coordinatorRestartAfter.add(partitionId);
    this.coordinatorRestartsRemaining.set(
      partitionId,
      (this.coordinatorRestartsRemaining.get(partitionId) ?? 0) + times,
    );
    return this;
  }

  workerCrashesAt(workerId, partitionId, rowId) {
    return this.workerCrashRules.some((rule) => rule({ workerId, partitionId, rowId }));
  }

  shouldRestartCoordinator(partitionId) {
    const remaining = this.coordinatorRestartsRemaining.get(partitionId) ?? 0;
    if (remaining > 0) {
      this.coordinatorRestartsRemaining.set(partitionId, remaining - 1);
      this.firedCoordinatorRestarts++;
      return true;
    }
    return false;
  }

}
