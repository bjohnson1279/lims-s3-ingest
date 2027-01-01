import { Readable } from "node:stream";
import { describe, expect, it, vi } from "vitest";
import { MockDlqHandler } from "../src/engine/dlqHandler";
import { IngestWorker, type WorkerConfig } from "../src/engine/ingestWorker";
import { deriveIdempotencyKey, type S3Notification } from "../src/ingestion/idempotency";
import type { BatchSnapshot, BatchStatus } from "../src/laboratory/batch";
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
  clock?: () => Date;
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

describe("sequencer and download failures", () => {
  it("rejects a malformed first sequencer without blocking later events for the object", async () => {
    const h = harness();
    h.objects.put(notif("1"), makePayload("BATCH-1"));

    expect(await h.worker.process(notif("not-hex"))).toMatchObject({
      kind: "FAILED_DLQ",
      reason: expect.stringContaining("InvalidSequencerError"),
    });
    expect(h.objects.fetches).toBe(0);
    expect((await h.worker.process(notif("10"))).kind).toBe("COMPLETED");
  });

  it.each([
    ["the newer", "12", "10"],
    ["the older", "10", "12"],
  ])("keeps the newest watermark when %s of two overlapping events finishes last", async (_name, slow, fast) => {
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    class SlowObject extends MemoryObjectSource {
      override async getObjectStream(n: S3Notification): Promise<Readable> {
        if (n.sequencer === slow) await gate;
        return super.getObjectStream(n);
      }
    }
    const h = harness({ objects: new SlowObject() });
    h.objects.put(notif("1"), makePayload("BATCH-1"));

    const last = h.worker.process(notif(slow));
    await new Promise((r) => setImmediate(r)); // let it read the (empty) watermark first
    await h.worker.process(notif(fast));
    release();
    await last;

    expect((await h.ledger.get("lims-raw:incoming/run.json"))?.lastSequencer).toBe("12");
    expect((await h.worker.process(notif("11"))).kind).toBe("STALE_DROPPED");
  });

  it("reports a dropped download as a read failure, and the event can be replayed", async () => {
    class FlakyObject extends MemoryObjectSource {
      override async getObjectStream(n: S3Notification): Promise<Readable> {
        if (this.fetches > 0) return super.getObjectStream(n);
        this.fetches++;
        return Readable.from(
          (async function* () {
            yield '{"batchNumber":"BATCH-1",';
            throw new Error("ECONNRESET");
          })(),
        );
      }
    }
    const h = harness({ objects: new FlakyObject() });
    h.objects.put(notif("1"), makePayload("BATCH-1"));

    expect(await h.worker.process(notif("1"))).toMatchObject({
      kind: "FAILED_DLQ",
      reason: "ObjectReadError: Could not read object body: ECONNRESET",
    });
    expect((await h.worker.process(notif("1"))).kind).toBe("COMPLETED");
  });
});

describe("sample ownership", () => {
  it("fails a batch that reuses another batch's sample code and keeps the first results", async () => {
    const h = harness();
    h.objects.put(notif("1", "a.json"), makePayload("BATCH-A", ["S-1"]));
    h.objects.put(notif("1", "b.json"), makePayload("BATCH-B", ["S-2", "S-1"]));
    await h.worker.process(notif("1", "a.json"));

    expect(await h.worker.process(notif("1", "b.json"))).toMatchObject({
      kind: "FAILED_DLQ",
      reason: expect.stringContaining('Sample "S-1" in batch BATCH-B already belongs to another batch'),
    });
    expect([...h.batches.samples.keys()]).toEqual(["S-1"]);
    expect((await h.batches.findByBatchNumber("BATCH-B"))?.status).toBe("FAILED");
  });
});

describe("workers that die or stall", () => {
  /** Parks each write that would leave `status` until released, like a worker that stopped mid-batch. */
  class StallingRepo extends MemoryBatchRepository {
    readonly parked: (() => void)[] = [];
    constructor(
      private readonly status: BatchStatus,
      private stalls: number,
    ) {
      super();
    }
    private async stall(s: BatchSnapshot): Promise<void> {
      if (s.status === this.status && this.stalls-- > 0) await new Promise<void>((r) => this.parked.push(r));
    }
    override async transition(...args: Parameters<MemoryBatchRepository["transition"]>) {
      await this.stall(args[0]);
      return super.transition(...args);
    }
    override async commitSamples(...args: Parameters<MemoryBatchRepository["commitSamples"]>) {
      await this.stall(args[0]);
      return super.commitSamples(...args);
    }
  }

  async function stalled(status: BatchStatus, stalls = 1) {
    let offset = 0;
    const clock = () => new Date(Date.now() + offset);
    const h = harness({ batches: new StallingRepo(status, stalls), idempotency: new MemoryIdempotencyStore(clock), clock });
    h.objects.put(notif("1"), makePayload("BATCH-1"));
    const first = h.worker.process(notif("1"));
    await vi.waitFor(() => expect(h.batches.parked).toHaveLength(1));
    return { ...h, first, passLease: () => (offset += 60_001) };
  }

  it.each(["PARSING", "VALIDATED"] as const)("a redelivery finishes a batch left %s", async (status) => {
    const h = await stalled(status);
    expect((await h.worker.process(notif("1"))).kind).toBe("IN_FLIGHT");

    h.passLease();
    await h.worker.process(notif("1"));
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe("COMPLETED");
    expect(h.batches.samples.size).toBe(3);
    expect(h.dlq.entries).toHaveLength(0);

    // The first worker was only slow: waking up must not undo anything.
    const { version } = (await h.batches.findByBatchNumber("BATCH-1"))!;
    h.batches.parked[0]!();
    expect((await h.first).kind).toBe("FAILED_DLQ");
    expect(await h.batches.findByBatchNumber("BATCH-1")).toMatchObject({ status: "COMPLETED", version });
  });

  it.each(["PARSING", "VALIDATED"] as const)("another upload takes over a %s batch only after the lease window", async (status) => {
    const h = await stalled(status);
    h.objects.put(notif("2", "second.json"), makePayload("BATCH-1"));
    await h.worker.process(notif("2", "second.json"));
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe(status);

    h.passLease();
    await h.worker.process(notif("3", "second.json"));
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe("COMPLETED");
  });

  it("a slow worker leaves the batch alone while its replacement is still working", async () => {
    const h = await stalled("PARSING", 3); // first worker's commit, then the takeover and its commit
    h.passLease();
    const second = h.worker.process(notif("1"));
    await vi.waitFor(() => expect(h.batches.parked).toHaveLength(2));
    h.batches.parked[1]!();
    await vi.waitFor(() => expect(h.batches.parked).toHaveLength(3));

    h.batches.parked[0]!();
    expect(await h.first).toMatchObject({ kind: "FAILED_DLQ", reason: expect.stringContaining("BatchTakenOverError") });
    expect((await h.batches.findByBatchNumber("BATCH-1"))?.status).toBe("PARSING");

    h.batches.parked[2]!();
    expect((await second).kind).toBe("COMPLETED");
  });
});
