import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import { MockDlqHandler } from "../src/engine/dlqHandler";
import { IngestWorker, type WorkerConfig } from "../src/engine/ingestWorker";
import { deriveIdempotencyKey, type S3Notification } from "../src/ingestion/idempotency";
import type { BatchSnapshot } from "../src/laboratory/batch";
import { OccCollisionError } from "../src/shared/errors";
import {
  MemoryBatchRepository,
  MemoryIdempotencyStore,
  MemoryLedgerStore,
  MemoryObjectSource,
  makePayload,
} from "./support/memory";

const notif = (sequencer: string, key = "incoming/run.json"): S3Notification => ({
  bucket: "lims-raw",
  key,
  eTag: `etag-${sequencer}`,
  sequencer,
});

interface Overrides<B> {
  batches?: B;
  idempotency?: MemoryIdempotencyStore;
  ledger?: MemoryLedgerStore;
  objects?: MemoryObjectSource;
  config?: Partial<WorkerConfig>;
}

function harness<B extends MemoryBatchRepository = MemoryBatchRepository>(overrides: Overrides<B> = {}) {
  const delays: number[] = [];
  const deps = {
    idempotency: new MemoryIdempotencyStore(),
    ledger: new MemoryLedgerStore(),
    objects: new MemoryObjectSource(),
    dlq: new MockDlqHandler(),
    sleep: async (ms: number) => void delays.push(ms),
    rng: () => 0.5,
    ...overrides,
    batches: overrides.batches ?? (new MemoryBatchRepository() as B),
  };
  return { ...deps, delays, worker: new IngestWorker(deps) };
}

/** Fails the first `failures` sample commits the way a lost version race does. */
class CollidingRepo extends MemoryBatchRepository {
  commits = 0;
  constructor(private readonly failures: number) {
    super();
  }
  override async commitSamples(...args: Parameters<MemoryBatchRepository["commitSamples"]>): Promise<BatchSnapshot> {
    if (this.commits++ < this.failures) throw new OccCollisionError("lost the race");
    return super.commitSamples(...args);
  }
}

describe("retries", () => {
  it("retries a lost race with growing, capped delays and then completes", async () => {
    const h = harness({ batches: new CollidingRepo(3), config: { baseDelayMs: 100, capDelayMs: 300 } });
    h.objects.put(notif("1"), makePayload("BATCH-1"));

    expect((await h.worker.process(notif("1"))).kind).toBe("COMPLETED");
    expect(h.delays).toEqual([50, 100, 150]); // half of 100, 200 and 400 capped at 300
    expect(h.batches.samples.size).toBe(3);
  });

  it("gives up after maxRetries, writes no samples and quarantines its own batch", async () => {
    const h = harness({ batches: new CollidingRepo(Infinity), config: { maxRetries: 2 } });
    h.objects.put(notif("1"), makePayload("BATCH-1"));

    const out = await h.worker.process(notif("1"));

    expect(out).toMatchObject({ kind: "FAILED_DLQ", reason: expect.stringContaining("after 3 attempts") });
    expect(h.batches.commits).toBe(3);
    expect(h.batches.samples.size).toBe(0);
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe("FAILED");
  });

  it("stops instead of writing when the batch was moved by someone else", async () => {
    class HijackedRepo extends CollidingRepo {
      override async commitSamples(...args: Parameters<MemoryBatchRepository["commitSamples"]>) {
        if (this.commits === 0) {
          const validated = await this.transition(args[0], "VALIDATED");
          await this.transition(validated, "COMPLETED");
        }
        return super.commitSamples(...args);
      }
    }
    const h = harness({ batches: new HijackedRepo(1) });
    h.objects.put(notif("1"), makePayload("BATCH-1"));

    const out = await h.worker.process(notif("1"));

    expect(out).toMatchObject({ kind: "FAILED_DLQ", reason: expect.stringContaining("InvalidTransitionError") });
    expect(h.batches.samples.size).toBe(0);
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe("COMPLETED");
  });
});

describe("leases and replay", () => {
  it("leaves a message alone while another worker holds its lease", async () => {
    const h = harness();
    await h.idempotency.acquire(deriveIdempotencyKey(notif("1")), 60_000);

    expect((await h.worker.process(notif("1"))).kind).toBe("IN_FLIGHT");
    expect(h.objects.fetches).toBe(0);
    expect(h.dlq.entries).toHaveLength(0);
  });

  it("can replay the same event once the cause of a failure is fixed", async () => {
    const h = harness();
    expect(await h.worker.process(notif("1"))).toMatchObject({ kind: "FAILED_DLQ", reason: expect.stringContaining("NoSuchKey") });

    h.objects.put(notif("1"), makePayload("BATCH-1"));
    expect((await h.worker.process(notif("1"))).kind).toBe("COMPLETED");
  });

  it("re-ingests a FAILED batch from a corrected upload", async () => {
    const h = harness();
    h.objects.put(notif("1"), makePayload("BATCH-1", ["S-1", "S-1"]));
    expect((await h.worker.process(notif("1"))).kind).toBe("FAILED_DLQ");

    h.objects.put(notif("2"), makePayload("BATCH-1", ["S-1", "S-2"]));
    expect(await h.worker.process(notif("2"))).toMatchObject({ kind: "COMPLETED", sampleCount: 2 });
  });
});

describe("failure isolation", () => {
  it("never downgrades a completed batch because of a later bad upload", async () => {
    const h = harness();
    h.objects.put(notif("1"), makePayload("BATCH-1"));
    await h.worker.process(notif("1"));

    h.objects.put(notif("2"), makePayload("BATCH-1", ["S-1", "S-1"]));
    expect((await h.worker.process(notif("2"))).kind).toBe("FAILED_DLQ");
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe("COMPLETED");
    expect(h.batches.samples.size).toBe(3);
  });

  it.each(["PARSING", "VALIDATED"] as const)("does not fail another worker's %s batch because of a bad upload", async (status) => {
    const h = harness();
    const parsing = await h.batches.transition(await h.batches.createPending("BATCH-1", {}), "PARSING");
    if (status === "VALIDATED") await h.batches.transition(parsing, "VALIDATED");
    h.objects.put(notif("1"), makePayload("BATCH-1", ["S-1", "S-1"]));

    expect((await h.worker.process(notif("1"))).kind).toBe("FAILED_DLQ");
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe(status);
  });

  it("keeps a completed batch when saving the watermark fails afterwards", async () => {
    class DownLedger extends MemoryLedgerStore {
      override async advance(): Promise<boolean> {
        throw new Error("ledger down");
      }
    }
    const h = harness({ ledger: new DownLedger() });
    h.objects.put(notif("1"), makePayload("BATCH-1"));

    expect(await h.worker.process(notif("1"))).toMatchObject({ kind: "FAILED_DLQ", reason: "Error: ledger down" });
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe("COMPLETED");
  });

  it("survives every cleanup step failing at once", async () => {
    class DownRepo extends MemoryBatchRepository {
      override async findByBatchNumber(): Promise<BatchSnapshot | null> {
        throw new Error("database down");
      }
    }
    class DownIdempotency extends MemoryIdempotencyStore {
      override async fail(): Promise<void> {
        throw new Error("database down");
      }
    }
    const dlq = { publish: async () => Promise.reject(new Error("queue down")) };
    const h = harness({ batches: new DownRepo(), idempotency: new DownIdempotency() });
    const worker = new IngestWorker({ ...h, dlq });
    h.objects.put(notif("1"), makePayload("BATCH-1", ["S-1", "S-1"]));

    expect(await worker.process(notif("1"))).toMatchObject({
      kind: "FAILED_DLQ",
      reason: expect.stringContaining("Duplicate sampleCode"),
    });
  });
});

/**
 * Confirmed bugs. `it.fails` passes while the bug exists and fails once it is fixed;
 * change it to `it` at that point.
 */
describe("known bugs", () => {
  it.fails("a malformed first sequencer does not block later events for the same object", async () => {
    const h = harness();
    h.objects.put(notif("1"), makePayload("BATCH-1"));
    await h.worker.process(notif("not-hex")); // accepted unchecked, then stored as the watermark

    expect((await h.worker.process(notif("10"))).kind).not.toBe("FAILED_DLQ");
  });

  it.fails("the watermark ends at the newest of two overlapping events", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    class SlowNewerObject extends MemoryObjectSource {
      override async getObjectStream(n: S3Notification): Promise<Readable> {
        if (n.sequencer === "12") await gate;
        return super.getObjectStream(n);
      }
    }
    const objects = new SlowNewerObject();
    const h = harness({ objects });
    objects.put(notif("1"), makePayload("BATCH-1"));

    const newer = h.worker.process(notif("12"));
    await new Promise((r) => setImmediate(r)); // let it read the (empty) watermark first
    await h.worker.process(notif("10"));
    release();
    await newer;

    expect((await h.ledger.get("lims-raw:incoming/run.json"))?.lastSequencer).toBe("12");
  });

  it.fails.each(["PARSING", "VALIDATED"] as const)("a batch left %s by a crashed worker can still complete", async (status) => {
    const h = harness();
    const parsing = await h.batches.transition(await h.batches.createPending("BATCH-1", {}), "PARSING");
    if (status === "VALIDATED") await h.batches.transition(parsing, "VALIDATED");
    h.objects.put(notif("1"), makePayload("BATCH-1"));

    await h.worker.process(notif("1")); // the redelivery after the crashed worker's lease expired

    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe("COMPLETED");
  });

  it.fails("a dropped download is not reported as malformed JSON", async () => {
    const objects = {
      getObjectStream: async () =>
        Readable.from(
          (async function* () {
            yield '{"batchNumber":"BATCH-1",';
            throw new Error("ECONNRESET");
          })(),
        ),
    };
    const h = harness();
    const worker = new IngestWorker({ ...h, objects });

    const out = await worker.process(notif("1"));
    expect(out.kind === "FAILED_DLQ" && out.reason).not.toContain("Malformed JSON");
  });
});
