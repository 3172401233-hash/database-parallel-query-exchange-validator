import { PartialAggregate } from './aggregator.js';

/**
 * ExchangeRef — reference-counted handle held by a worker against an
 * exchange channel. A cancelled/crashed worker must drop every reference so
 * the cluster can tear the query down and reclaim its memory deterministically.
 */
export class ExchangeRef {
  constructor(channel) {
    this.channel = channel;
    this.refs = 1;
    this.released = false;
  }

  retain() {
    if (this.released) throw new Error('use after release');
    this.refs++;
    return this;
  }

  release() {
    if (this.released) return 0;
    this.refs--;
    if (this.refs === 0) {
      this.released = true;
      return 1;
    }
    return 0;
  }

  releaseAll() {
    if (this.released) return 0;
    const dropped = this.refs;
    this.refs = 0;
    this.released = true;
    return dropped;
  }
}

/**
 * Worker — executes one partition at a time for the coordinator. It only
 * accepts commands carrying its current epoch; commands from a stale
 * coordinator (after a split-brain restart) are rejected with RejectEpoch.
 */
export class Worker {
  constructor(workerId, cluster, spillStore, limits) {
    this.workerId = workerId;
    this.cluster = cluster;
    this.spillStore = spillStore;
    this.limits = limits;
    this.epoch = -1;
    this.queryId = null;
    this.alive = true;
    this.busy = false;
    /** @type {ExchangeRef|null} */
    this.exchangeRef = null;
    /** reservation ids currently held */
    this.heldReservations = new Set();
    this.rejectedStaleCommands = 0;
    this.cancelled = false;
    this.memoryPool = null;
    /** Simulated per-row processing cost in microseconds (0 = off). */
    this.costMicrosPerRow = limits.costMicrosPerRow ?? 0;
  }

  register(queryId, epoch, channel, memoryPool) {
    this.queryId = queryId;
    this.epoch = epoch;
    this.alive = true;
    this.cancelled = false;
    this.exchangeRef = new ExchangeRef(channel);
    this.memoryPool = memoryPool;
  }

  /** Reconnect after a worker restart; old references must already be gone. */
  reconnect(queryId, epoch, channel, memoryPool) {
    if (this.exchangeRef && !this.exchangeRef.released) {
      throw new Error(`worker ${this.workerId} reconnected while holding exchange refs`);
    }
    this.register(queryId, epoch, channel, memoryPool);
  }

  /**
   * Process a partition. Returns a partition result or throws WorkerCrashed.
   */
  async processPartition(partition, coordinatorEpoch) {
    if (coordinatorEpoch !== this.epoch) {
      this.rejectedStaleCommands++;
      throw new Error(
        `worker ${this.workerId} rejected command epoch=${coordinatorEpoch} current=${this.epoch}`,
      );
    }
    this.busy = true;
    try {
      const partial = new PartialAggregate(this.epoch);
      const rowIds = [];
      let bufferedRows = [];
      let bufferedBytes = 0;
      let seq = 0;

      for (const row of partition.rows) {
        if (this.costMicrosPerRow > 0) {
          const until = performance.now() + this.costMicrosPerRow / 1000;
          while (performance.now() < until) {
            // Busy-wait models deterministic CPU work per row.
          }
        }
        // Fault injection: crash mid-partition, before commit.
        if (this.cluster.faultPlan.workerCrashesAt(this.workerId, partition.id, row.id)) {
          this._crash();
          throw new WorkerCrashed(this.workerId, partition.id, this.epoch);
        }
        partial.addRow(row);
        rowIds.push(row.id);
        bufferedRows.push(row);
        bufferedBytes += row.bytes;

        if (bufferedBytes >= this.limits.exchangeMemoryBytes / 4 || bufferedRows.length >= 64) {
          await this._flush(bufferedRows, bufferedBytes, partition.id, seq++);
          bufferedRows = [];
          bufferedBytes = 0;
        }
      }

      if (bufferedRows.length > 0) {
        await this._flush(bufferedRows, bufferedBytes, partition.id, seq++);
      }

      return {
        workerId: this.workerId,
        partitionId: partition.id,
        epoch: this.epoch,
        partial,
        rowIds,
      };
    } finally {
      this.busy = false;
    }
  }

  /**
   * Push a batch into the exchange. Memory pressure spills before queueing;
   * if the bounded queue is itself full the batch spills immediately rather
   * than parking — parking here would deadlock, since the coordinator only
   * drains the queue after the worker reports completion. All spill files are
   * bound to this worker's epoch.
   */
  async _flush(rows, bytes, partitionId, seq) {
    const reservationId = `e${this.epoch}:${this.workerId}:${partitionId}:${seq}`;
    if (!this.memoryPool.reserve(reservationId, bytes, this.epoch)) {
      this._spill(rows, bytes, partitionId);
      return;
    }
    this.heldReservations.add(reservationId);

    const batch = { epoch: this.epoch, partitionId, seq, rows, bytes };
    const outcome = this.cluster.channel(this.queryId).push(batch, this.epoch);
    if (outcome === 'stale') {
      this._releaseReservation(reservationId);
      throw new WorkerCrashed(this.workerId, partitionId, this.epoch, 'stale');
    }
    if (outcome === 'full') {
      this._releaseReservation(reservationId);
      this._spill(rows, bytes, partitionId);
      return;
    }
    this._releaseReservation(reservationId);
  }

  _spill(rows, bytes, partitionId) {
    const fileId = this.spillStore.write(this.queryId, this.epoch, partitionId, rows, bytes);
    if (fileId === null) {
      throw new Error(`spill quota exceeded for query ${this.queryId}`);
    }
    return fileId;
  }

  _releaseReservation(reservationId) {
    if (this.heldReservations.delete(reservationId)) {
      this.memoryPool.release(reservationId);
    }
  }

  _crash() {
    this.alive = false;
    this.busy = false;
    this._releaseAllResources();
    this.queryId = null;
    this.epoch = -1;
    this.cluster.onWorkerCrash(this.workerId);
  }

  /** Deterministic cancellation: drop refs, free memory, mark idle. */
  cancel() {
    this.cancelled = true;
    this.busy = false;
    this._releaseAllResources();
    this.queryId = null;
    this.epoch = -1;
  }

  _releaseAllResources() {
    for (const id of this.heldReservations) this.memoryPool?.release(id);
    this.heldReservations.clear();
    if (this.exchangeRef) {
      this.exchangeRef.releaseAll();
      this.exchangeRef = null;
    }
  }

  holdsExchangeRefs() {
    return this.exchangeRef !== null && !this.exchangeRef.released;
  }
}

export class WorkerCrashed extends Error {
  constructor(workerId, partitionId, epoch, reason = 'crash') {
    super(`worker ${workerId} crashed on partition ${partitionId} (epoch ${epoch}, ${reason})`);
    this.name = 'WorkerCrashed';
    this.workerId = workerId;
    this.partitionId = partitionId;
    this.epoch = epoch;
    this.reason = reason;
  }
}
