/**
 * MemoryPool — a bounded byte accounting pool shared by all workers of a
 * query. Every reservation is tagged with the owning epoch so that when an
 * attempt is aborted all of its outstanding memory is reclaimed atomically,
 * even if the worker that allocated it has already crashed.
 */
export class MemoryPool {
  constructor(capacityBytes) {
    this.capacityBytes = capacityBytes;
    this.usedBytes = 0;
    this.highWaterBytes = 0;
    /** @type {Map<string, number>} reservationId -> bytes */
    this.reservations = new Map();
    /** @type {Map<number, number>} epoch -> bytes */
    this.byEpoch = new Map();
  }

  reserve(reservationId, bytes, epoch) {
    if (this.usedBytes + bytes > this.capacityBytes) {
      return false;
    }
    if (this.reservations.has(reservationId)) {
      throw new Error(`double reservation: ${reservationId}`);
    }
    this.reservations.set(reservationId, bytes);
    this.byEpoch.set(epoch, (this.byEpoch.get(epoch) ?? 0) + bytes);
    this.usedBytes += bytes;
    this.highWaterBytes = Math.max(this.highWaterBytes, this.usedBytes);
    return true;
  }

  release(reservationId) {
    const bytes = this.reservations.get(reservationId);
    if (bytes === undefined) return 0;
    this.reservations.delete(reservationId);
    this.usedBytes -= bytes;
    return bytes;
  }

  /**
   * Reclaim every reservation belonging to a dead epoch. Called from the
   * abort path and again defensively when a worker reconnects.
   */
  reclaimEpoch(epoch) {
    let reclaimed = 0;
    for (const [id, bytes] of this.reservations) {
      if (id.startsWith(`e${epoch}:`)) {
        this.reservations.delete(id);
        this.usedBytes -= bytes;
        reclaimed += bytes;
      }
    }
    this.byEpoch.delete(epoch);
    return reclaimed;
  }

  epochBytes(epoch) {
    return this.byEpoch.get(epoch) ?? 0;
  }

  hasLeaks() {
    return this.reservations.size !== 0 || this.usedBytes !== 0;
  }
}

/**
 * SpillStore — generation-safe spill files. Every file is bound to the exact
 * epoch that wrote it. A reader presenting a newer epoch is rejected, which is
 * the mechanism that stops a new coordinator from consuming stale spill
 * produced by an aborted attempt.
 */
export class SpillStore {
  constructor(maxBytesPerQuery) {
    this.maxBytesPerQuery = maxBytesPerQuery;
    /** @type {Map<string, {epoch:number, partitionId:number, bytes:number, rows:Array, consumed:boolean}>} */
    this.files = new Map();
    this.bytesByQuery = new Map();
    this.nextFileId = 1;
    this.rejectedReads = 0;
  }

  write(queryId, epoch, partitionId, rows, rowBytes) {
    const used = this.bytesByQuery.get(queryId) ?? 0;
    if (used + rowBytes > this.maxBytesPerQuery) {
      return null;
    }
    const id = `${queryId}/e${epoch}/p${partitionId}/spill-${this.nextFileId++}`;
    this.files.set(id, { epoch, partitionId, bytes: rowBytes, rows, consumed: false });
    this.bytesByQuery.set(queryId, used + rowBytes);
    return id;
  }

  /**
   * @throws when the caller's epoch does not match the file epoch — stale
   *         spill from an aborted attempt must never be consumed.
   */
  read(fileId, epoch) {
    const file = this.files.get(fileId);
    if (!file) throw new Error(`unknown spill file: ${fileId}`);
    if (file.epoch !== epoch) {
      this.rejectedReads++;
      throw new Error(
        `stale spill read rejected: file=${fileId} fileEpoch=${file.epoch} callerEpoch=${epoch}`,
      );
    }
    file.consumed = true;
    return file.rows;
  }

  /** Delete every spill file belonging to an aborted epoch. */
  deleteEpoch(queryId, epoch) {
    let removed = 0;
    const prefix = `${queryId}/e${epoch}/`;
    for (const [id, file] of this.files) {
      if (id.startsWith(prefix)) {
        this.files.delete(id);
        const used = this.bytesByQuery.get(queryId) ?? 0;
        this.bytesByQuery.set(queryId, Math.max(0, used - file.bytes));
        removed++;
      }
    }
    return removed;
  }

  /** Delete every spill file of a query, regardless of generation. */
  deleteQuery(queryId) {
    let removed = 0;
    const prefix = `${queryId}/`;
    for (const id of [...this.files.keys()]) {
      if (id.startsWith(prefix)) {
        this.files.delete(id);
        removed++;
      }
    }
    this.bytesByQuery.delete(queryId);
    return removed;
  }

  queryBytes(queryId) {
    return this.bytesByQuery.get(queryId) ?? 0;
  }

  filesForEpoch(queryId, epoch) {
    const prefix = `${queryId}/e${epoch}/`;
    return [...this.files.keys()].filter((id) => id.startsWith(prefix));
  }
}
