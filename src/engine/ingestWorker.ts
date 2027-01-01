import { randomUUID } from "node:crypto";
import { isNewerThanWatermark, parseS3Sequencer } from "../ingestion/sequencer";
import { deriveIdempotencyKey, type IdempotencyStore, type S3Notification } from "../ingestion/idempotency";
import { ledgerKey, type LedgerStore } from "../ingestion/ledger";
import type { ObjectSource } from "../ingestion/objectSource";
import { parseIngestionPayload } from "../ingestion/streamParser";
import { isClaimable, type BatchRepository, type BatchSnapshot, type BatchStatus } from "../laboratory/batch";
import {
  BatchBusyError,
  BatchTakenOverError,
  InvalidTransitionError,
  OccCollisionError,
  OccExhaustedError,
  PayloadValidationError,
  RetryableConcurrencyError,
} from "../shared/errors";
import type { JsonObject, JsonValue } from "../shared/json";
import { computeBackoffDelay, sleep as realSleep } from "./backoff";
import type { DlqHandler } from "./dlqHandler";

export interface WorkerConfig {
  /** Idempotency lease window; must exceed worst-case processing time. */
  leaseMs: number;
  /** Retries AFTER the first attempt (so total attempts = maxRetries + 1). */
  maxRetries: number;
  baseDelayMs: number;
  capDelayMs: number;
}

export const DEFAULT_WORKER_CONFIG: WorkerConfig = {
  leaseMs: 60_000,
  maxRetries: 3,
  baseDelayMs: 150,
  capDelayMs: 2_000,
};

export interface IngestWorkerDeps {
  idempotency: IdempotencyStore;
  ledger: LedgerStore;
  batches: BatchRepository;
  objects: ObjectSource;
  dlq: DlqHandler;
  config?: Partial<WorkerConfig>;
  clock?: () => Date;
  sleep?: (ms: number) => Promise<void>;
  rng?: () => number;
}

export type IngestOutcome =
  | { kind: "COMPLETED"; batchId: string; batchNumber: string; sampleCount: number }
  /** Same S3 event already finished: cached response, zero writes. */
  | { kind: "DUPLICATE_REPLAY"; cached: JsonValue | null }
  /** Another worker holds a live lease; message should be redelivered later. */
  | { kind: "IN_FLIGHT"; lockedUntil: Date }
  /** Sequencer <= watermark: silently dropped. */
  | { kind: "STALE_DROPPED"; sequencer: string; watermark: string }
  /** Batch already VALIDATED/COMPLETED by a different notification; nothing to do. */
  | { kind: "SKIPPED_ALREADY_INGESTED"; batchNumber: string; status: BatchStatus }
  | { kind: "FAILED_DLQ"; reason: string };

/** Per-invocation scratch state. Never shared across messages, so workers are fully concurrent. */
interface RunContext {
  /** Set only after WE won the PENDING/FAILED -> PARSING OCC write. Gates failure cleanup. */
  owned: BatchSnapshot | null;
  /** Stored on the batch when claiming it, so a worker that was taken over can tell it lost ownership. */
  readonly claimId: string;
}

const ingestionField = (batch: BatchSnapshot, field: "eventKey" | "claimId"): JsonValue | undefined => {
  const ingestion = batch.metadata["ingestion"];
  return typeof ingestion === "object" && ingestion !== null && !Array.isArray(ingestion) ? ingestion[field] : undefined;
};

export class IngestWorker {
  private readonly cfg: WorkerConfig;
  private readonly now: () => Date;
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly rng: () => number;

  constructor(private readonly deps: IngestWorkerDeps) {
    this.cfg = { ...DEFAULT_WORKER_CONFIG, ...deps.config };
    this.now = deps.clock ?? (() => new Date());
    this.sleep = deps.sleep ?? realSleep;
    this.rng = deps.rng ?? Math.random;
  }

  async process(n: S3Notification): Promise<IngestOutcome> {
    const idemKey = deriveIdempotencyKey(n);

    // 1. Idempotency lease. Replays return from here without touching anything else.
    const lease = await this.deps.idempotency.acquire(idemKey, this.cfg.leaseMs);
    if (lease.state === "COMPLETED") return { kind: "DUPLICATE_REPLAY", cached: lease.responseData };
    if (lease.state === "IN_PROGRESS") return { kind: "IN_FLIGHT", lockedUntil: lease.lockedUntil };

    const ctx: RunContext = { owned: null, claimId: randomUUID() };
    try {
      return await this.run(n, idemKey, ctx);
    } catch (err) {
      return this.isolatePoisonPill(n, idemKey, ctx, err);
    }
  }

  private async run(n: S3Notification, idemKey: string, ctx: RunContext): Promise<IngestOutcome> {
    parseS3Sequencer(n.sequencer); // reject before it can be stored as the watermark
    const wmKey = ledgerKey(n.bucket, n.key);

    // 2. Sequencer guard (read side). The watermark only advances at the end, so a crash
    //    mid-flight never causes the retry of the same event to be dropped as "stale".
    const ledgerRow = await this.deps.ledger.get(wmKey);
    const watermark = ledgerRow?.lastSequencer ?? null;
    if (watermark !== null && !isNewerThanWatermark(n.sequencer, watermark)) {
      await this.deps.idempotency.complete(idemKey, { status: "STALE_DROPPED", sequencer: n.sequencer, watermark });
      return { kind: "STALE_DROPPED", sequencer: n.sequencer, watermark };
    }

    // 3. Stream + validate. Nothing is mutated until the whole payload is known-good.
    const payload = await parseIngestionPayload(await this.deps.objects.getObjectStream(n));
    const { batchNumber } = payload;

    // 4. OCC claim: PENDING_INGESTION|FAILED -> PARSING. Exactly one racing worker wins;
    //    losers get OccCollisionError, back off, re-read, and observe the winner's state.
    const claim = await this.withOccRetry(async () => {
      const batch =
        (await this.deps.batches.findByBatchNumber(batchNumber)) ??
        (await this.deps.batches.createPending(batchNumber, {}));
      const abandoned = this.isAbandoned(batch, idemKey);
      if (batch.status === "PARSING" && !abandoned) {
        throw new BatchBusyError(`Batch ${batchNumber} is being parsed by another worker`);
      }
      if (batch.status === "VALIDATED" && abandoned) {
        // The samples are already committed; only the last step is missing.
        return { skipped: await this.complete(batch), owned: null };
      }
      if (batch.status !== "PARSING" && !isClaimable(batch.status)) return { skipped: batch, owned: null };
      const owned = await this.deps.batches.transition(batch, "PARSING", {
        ingestion: {
          sourceInstrument: payload.sourceInstrument,
          sourceTimestamp: payload.timestamp,
          s3Key: n.key,
          eventKey: idemKey,
          claimId: ctx.claimId,
        },
      });
      return { skipped: null, owned };
    });
    if (claim.skipped !== null) {
      await this.finish(n, idemKey, wmKey, watermark, {
        status: "SKIPPED_ALREADY_INGESTED",
        batchNumber,
        batchStatus: claim.skipped.status,
      });
      return { kind: "SKIPPED_ALREADY_INGESTED", batchNumber, status: claim.skipped.status };
    }
    ctx.owned = claim.owned;

    // 5. Samples + PARSING -> VALIDATED in a single transaction (all-or-nothing).
    ctx.owned = await this.withOccRetry((attempt) =>
      this.refreshOwned(ctx, "PARSING", attempt).then((snap) =>
        this.deps.batches.commitSamples(snap, payload.samples, "VALIDATED", {
          sampleCount: payload.samples.length,
        }),
      ),
    );

    // 6. VALIDATED -> COMPLETED, then advance watermark and release the lease (cache response).
    const done = await this.withOccRetry((attempt) =>
      this.refreshOwned(ctx, "VALIDATED", attempt).then((snap) => this.complete(snap)),
    );
    ctx.owned = done;
    await this.finish(n, idemKey, wmKey, watermark, {
      status: "COMPLETED",
      batchId: done.id,
      batchNumber,
      sampleCount: payload.samples.length,
      version: done.version,
    });
    return { kind: "COMPLETED", batchId: done.id, batchNumber, sampleCount: payload.samples.length };
  }

  private complete(batch: BatchSnapshot): Promise<BatchSnapshot> {
    return this.deps.batches.transition(batch, "COMPLETED", { completedAt: this.now().toISOString() });
  }

  /**
   * True when the worker that left the batch in PARSING/VALIDATED is gone. Either it was handling
   * this same event, whose lease we now hold, or the batch has not moved for a whole lease window.
   * A worker that was merely slow is fenced off by the version check and its claimId.
   */
  private isAbandoned(batch: BatchSnapshot, idemKey: string): boolean {
    return (
      ingestionField(batch, "eventKey") === idemKey ||
      this.now().getTime() - batch.updatedAt.getTime() > this.cfg.leaseMs
    );
  }

  /** Advances the sequencer watermark (CAS), then marks the lease COMPLETED with the cached response. */
  private async finish(
    n: S3Notification,
    idemKey: string,
    wmKey: string,
    previousWatermark: string | null,
    response: JsonObject,
  ): Promise<void> {
    // A lost CAS may have been lost to an OLDER event, so re-read and only stop at a newer watermark.
    await this.withOccRetry(async (attempt) => {
      const current =
        attempt === 0 ? previousWatermark : ((await this.deps.ledger.get(wmKey))?.lastSequencer ?? null);
      if (!isNewerThanWatermark(n.sequencer, current)) return;
      const advanced = await this.deps.ledger.advance(
        { s3Key: wmKey, lastSequencer: n.sequencer, eTag: n.eTag, status: String(response["status"]) },
        current,
      );
      if (!advanced) throw new OccCollisionError(`Watermark of ${wmKey} moved past ${current ?? "(none)"}`);
    });
    await this.deps.idempotency.complete(idemKey, response);
  }

  /** First attempt trusts the in-memory snapshot (we just wrote it); retries re-read. */
  private async refreshOwned(ctx: RunContext, expected: BatchStatus, attempt: number): Promise<BatchSnapshot> {
    const owned = ctx.owned;
    if (owned === null) throw new InvalidTransitionError("UNOWNED", expected);
    if (attempt === 0) return owned;
    const fresh = await this.deps.batches.findByBatchNumber(owned.batchNumber);
    if (fresh === null || fresh.id !== owned.id || fresh.status !== expected) {
      throw new InvalidTransitionError(fresh?.status ?? "MISSING", expected);
    }
    if (ingestionField(fresh, "claimId") !== ctx.claimId) {
      throw new BatchTakenOverError(owned.batchNumber);
    }
    return fresh;
  }

  /** Bounded retries (maxRetries) with exponential backoff + full jitter; only for concurrency errors. */
  private async withOccRetry<T>(fn: (attempt: number) => Promise<T>): Promise<T> {
    let last: Error | null = null;
    for (let attempt = 0; attempt <= this.cfg.maxRetries; attempt++) {
      try {
        return await fn(attempt);
      } catch (err) {
        if (!(err instanceof RetryableConcurrencyError)) throw err;
        last = err;
        if (attempt < this.cfg.maxRetries) {
          await this.sleep(computeBackoffDelay(attempt, this.cfg, this.rng));
        }
      }
    }
    throw new OccExhaustedError(this.cfg.maxRetries + 1, last ?? new Error("unknown"));
  }

  /**
   * Terminal-failure path. Order matters:
   *  a) quarantine the batch (FAILED + metadata) — only if we own it / it is untouched
   *  b) mark the lease FAILED so a deliberate replay can re-acquire it
   *  c) hand off to the DLQ
   * Each step is best-effort and isolated so a failing cleanup never throws out of the
   * worker (which would stall the consumer slot and trigger a hot redelivery loop).
   */
  private async isolatePoisonPill(
    n: S3Notification,
    idemKey: string,
    ctx: RunContext,
    err: unknown,
  ): Promise<IngestOutcome> {
    const error = err instanceof Error ? err : new Error(String(err));
    const batchNumber =
      ctx.owned?.batchNumber ?? (error instanceof PayloadValidationError ? error.batchNumber : undefined);
    const failure: JsonObject = {
      failure: { name: error.name, message: error.message, at: this.now().toISOString(), s3Key: n.key },
    };

    try {
      if (ctx.owned !== null) {
        // Only while our claim still stands; a worker that took the batch over is left alone.
        await this.quarantine(ctx.owned.batchNumber, ["PARSING", "VALIDATED"], failure, false, ctx.claimId);
      } else if (error instanceof PayloadValidationError && batchNumber !== undefined) {
        // Never downgrade a batch that has other (good) data: only touch untouched PENDING rows.
        await this.quarantine(batchNumber, ["PENDING_INGESTION"], failure, true);
      }
    } catch {
      /* swallowed: see doc comment */
    }
    try {
      await this.deps.idempotency.fail(idemKey, `${error.name}: ${error.message}`);
    } catch {
      /* lease will simply expire */
    }
    try {
      await this.deps.dlq.publish({
        notification: n,
        idempotencyKey: idemKey,
        ...(batchNumber !== undefined ? { batchNumber } : {}),
        errorName: error.name,
        errorMessage: error.message,
        failedAt: this.now().toISOString(),
      });
    } catch {
      /* DLQ outage must not crash the consumer */
    }
    return { kind: "FAILED_DLQ", reason: `${error.name}: ${error.message}` };
  }

  private async quarantine(
    batchNumber: string,
    fromStates: readonly BatchStatus[],
    failure: JsonObject,
    createIfMissing: boolean,
    claimId?: string,
  ): Promise<void> {
    await this.withOccRetry(async () => {
      let batch = await this.deps.batches.findByBatchNumber(batchNumber);
      if (batch === null && createIfMissing) batch = await this.deps.batches.createPending(batchNumber, {});
      if (batch === null || !fromStates.includes(batch.status)) return;
      if (claimId !== undefined && ingestionField(batch, "claimId") !== claimId) return;
      await this.deps.batches.transition(batch, "FAILED", failure);
    });
  }
}
