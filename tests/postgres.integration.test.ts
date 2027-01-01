import { PrismaClient } from "@prisma/client";
import { afterAll, beforeEach, describe, expect, it } from "vitest";
import { MockDlqHandler } from "../src/engine/dlqHandler";
import { IngestWorker } from "../src/engine/ingestWorker";
import { PrismaIdempotencyStore, type S3Notification } from "../src/ingestion/idempotency";
import { PrismaLedgerStore } from "../src/ingestion/ledger";
import { PrismaBatchRepository } from "../src/laboratory/prismaBatchRepository";
import { InvalidTransitionError, OccCollisionError, SampleOwnershipError } from "../src/shared/errors";
import { MemoryObjectSource, makePayload } from "./support/memory";

/** Runs only when DATABASE_URL points at a migrated Postgres (docker compose provides one). */
const enabled = Boolean(process.env["DATABASE_URL"]);

describe.skipIf(!enabled)("Postgres integration", () => {
  const prisma = new PrismaClient();
  const idempotency = new PrismaIdempotencyStore(prisma);

  const build = () => {
    const objects = new MemoryObjectSource();
    const dlq = new MockDlqHandler();
    const worker = new IngestWorker({
      idempotency,
      ledger: new PrismaLedgerStore(prisma),
      batches: new PrismaBatchRepository(prisma),
      objects,
      dlq,
      config: { baseDelayMs: 300, capDelayMs: 3000 }, // give real DB transactions headroom during concurrency tests
    });
    return { objects, dlq, worker };
  };
  const notif = (key: string, sequencer: string): S3Notification => ({
    bucket: "lims-raw",
    key,
    eTag: "etag",
    sequencer,
  });

  beforeEach(async () => {
    await prisma.sample.deleteMany();
    await prisma.sampleBatch.deleteMany();
    await prisma.ingestionIdempotency.deleteMany();
    await prisma.s3IngestionLedger.deleteMany();
  });
  afterAll(async () => prisma.$disconnect());

  it("lease acquisition is atomic: 10 concurrent callers, exactly one ACQUIRED", async () => {
    const results = await Promise.all(Array.from({ length: 10 }, () => idempotency.acquire("k1", 60_000)));
    expect(results.filter((r) => r.state === "ACQUIRED")).toHaveLength(1);
    expect(results.filter((r) => r.state === "IN_PROGRESS")).toHaveLength(9);
  });

  it("an expired lease can be taken over, a FAILED one can be re-acquired, a COMPLETED one cannot", async () => {
    expect((await idempotency.acquire("k2", -1_000)).state).toBe("ACQUIRED"); // born expired
    expect((await idempotency.acquire("k2", 60_000)).state).toBe("ACQUIRED"); // takeover
    await idempotency.fail("k2", "boom");
    expect((await idempotency.acquire("k2", 60_000)).state).toBe("ACQUIRED");
    await idempotency.complete("k2", { ok: true });
    expect(await idempotency.acquire("k2", 60_000)).toEqual({ state: "COMPLETED", responseData: { ok: true } });
  });

  it("5 concurrent workers on one batchNumber: one COMPLETED, no DLQ, samples written once", async () => {
    const { worker, objects, dlq } = build();
    const ns = [1, 2, 3, 4, 5].map((i) => notif(`incoming/r${i}.json`, `0A${i}`));
    for (const n of ns) objects.put(n, makePayload("BATCH-PG-1"));

    const outcomes = await Promise.all(ns.map((n) => worker.process(n)));

    expect(outcomes.filter((o) => o.kind === "COMPLETED")).toHaveLength(1);
    expect(dlq.entries.map((e) => e.errorMessage)).toEqual([]); // surfaces the reason if this ever fails
    expect(outcomes.filter((o) => o.kind === "FAILED_DLQ")).toHaveLength(0);
    const batch = await prisma.sampleBatch.findUniqueOrThrow({ where: { batchNumber: "BATCH-PG-1" } });
    expect(batch.status).toBe("COMPLETED");
    expect(batch.version).toBe(4);
    expect(await prisma.sample.count()).toBe(3);
  });

  it("replay returns the cached response with no version bump", async () => {
    const { worker, objects } = build();
    const n = notif("incoming/a.json", "0AB");
    objects.put(n, makePayload("BATCH-PG-2"));
    expect((await worker.process(n)).kind).toBe("COMPLETED");
    const before = await prisma.sampleBatch.findUniqueOrThrow({ where: { batchNumber: "BATCH-PG-2" } });

    expect((await worker.process(n)).kind).toBe("DUPLICATE_REPLAY");

    const after = await prisma.sampleBatch.findUniqueOrThrow({ where: { batchNumber: "BATCH-PG-2" } });
    expect(after.version).toBe(before.version);
    expect(objects.fetches).toBe(1);
  });

  it("poison payload marks the batch FAILED with failure metadata", async () => {
    const { worker, objects, dlq } = build();
    const n = notif("incoming/bad.json", "1");
    objects.put(n, makePayload("BATCH-PG-3", ["S-1", "S-1"]));
    expect((await worker.process(n)).kind).toBe("FAILED_DLQ");
    const batch = await prisma.sampleBatch.findUniqueOrThrow({ where: { batchNumber: "BATCH-PG-3" } });
    expect(batch.status).toBe("FAILED");
    expect(batch.metadata).toHaveProperty("failure");
    expect(dlq.entries).toHaveLength(1);
  });

  describe("PrismaBatchRepository", () => {
    const repo = new PrismaBatchRepository(prisma);
    const row = (sampleCode: string, results: Record<string, string | number> = { ct: 1 }) => ({
      sampleCode,
      assayType: "PCR",
      results,
    });
    const claim = async (batchNumber: string) => repo.transition(await repo.createPending(batchNumber, {}), "PARSING");

    it("concurrent creation of one batch number yields a single row", async () => {
      const made = await Promise.all(Array.from({ length: 5 }, () => repo.createPending("BATCH-NEW", {})));
      expect(new Set(made.map((b) => b.id)).size).toBe(1);
      expect(await prisma.sampleBatch.count()).toBe(1);
    });

    it("commits more samples than one chunk and merges metadata", async () => {
      const batch = await claim("BATCH-BIG");
      const rows = Array.from({ length: 450 }, (_, i) => row(`S-${i}`));
      const next = await repo.commitSamples({ ...batch, metadata: { a: 1 } }, rows, "VALIDATED", { b: 2 });

      expect(next).toMatchObject({ status: "VALIDATED", version: batch.version + 1, metadata: { a: 1, b: 2 } });
      expect(await repo.findByBatchNumber("BATCH-BIG")).toEqual(next);
      expect(await prisma.sample.count({ where: { batchId: batch.id } })).toBe(450);
    }, 20_000);

    it("rolls back the samples and the status when one sample cannot be stored", async () => {
      const batch = await claim("BATCH-ROLLBACK");
      const rows = [row("S-1"), row("S-2", { note: "\u0000" })]; // Postgres jsonb rejects NUL

      await expect(repo.commitSamples(batch, rows, "VALIDATED")).rejects.toThrow();

      expect(await prisma.sample.count()).toBe(0);
      expect(await repo.findByBatchNumber("BATCH-ROLLBACK")).toEqual(batch);
    });

    it("rejects a stale snapshot without writing samples", async () => {
      const stale = await claim("BATCH-STALE");
      await repo.transition(stale, "FAILED");

      await expect(repo.commitSamples(stale, [row("S-1")], "VALIDATED")).rejects.toThrow(OccCollisionError);
      expect(await prisma.sample.count()).toBe(0);
    });

    it("rejects an illegal transition", async () => {
      const batch = await repo.createPending("BATCH-ILLEGAL", {});
      await expect(repo.transition(batch, "COMPLETED")).rejects.toThrow(InvalidTransitionError);
    });

    it("rejects a sample code owned by another batch, writing nothing", async () => {
      await repo.commitSamples(await claim("BATCH-A"), [row("SHARED", { ct: 1 })], "VALIDATED");
      const second = await claim("BATCH-B");

      await expect(repo.commitSamples(second, [row("NEW"), row("SHARED", { ct: 99 })], "VALIDATED")).rejects.toThrow(
        SampleOwnershipError,
      );

      expect(await prisma.sample.findMany({ select: { sampleCode: true, results: true } })).toEqual([
        { sampleCode: "SHARED", results: { ct: 1 } },
      ]);
      expect(await repo.findByBatchNumber("BATCH-B")).toEqual(second);
    });

    it("gives a sample code to exactly one of two batches racing for it", async () => {
      const batches = await Promise.all(["BATCH-A", "BATCH-B"].map(claim));
      const results = await Promise.allSettled(
        batches.map((b) => repo.commitSamples(b, [row("SHARED", { by: b.batchNumber })], "VALIDATED")),
      );

      const winner = batches[results.findIndex((r) => r.status === "fulfilled")]!;
      const lost = results.filter((r) => r.status === "rejected");
      expect(lost).toHaveLength(1);
      expect(lost[0]!.reason).toBeInstanceOf(SampleOwnershipError);
      expect(await prisma.sample.findMany({ select: { batchId: true, results: true } })).toEqual([
        { batchId: winner.id, results: { by: winner.batchNumber } },
      ]);
    });

    it("lets a batch update its own samples", async () => {
      const first = await repo.commitSamples(await claim("BATCH-A"), [row("S-1", { ct: 1 })], "VALIDATED");
      const again = await repo.transition(await repo.transition(first, "FAILED"), "PARSING");
      await repo.commitSamples(again, [row("S-1", { ct: 2 })], "VALIDATED");

      expect(await prisma.sample.findMany({ select: { results: true, version: true } })).toEqual([
        { results: { ct: 2 }, version: 2 },
      ]);
    });
  });

  it.each(["PARSING", "VALIDATED"] as const)("finishes a batch stuck in %s for longer than the lease", async (status) => {
    const { worker, objects } = build();
    await prisma.sampleBatch.create({
      data: { batchNumber: "BATCH-STUCK", status, updatedAt: new Date(Date.now() - 3_600_000) },
    });
    const n = notif("incoming/stuck.json", "1");
    objects.put(n, makePayload("BATCH-STUCK"));

    await worker.process(n);

    const batch = await prisma.sampleBatch.findUniqueOrThrow({ where: { batchNumber: "BATCH-STUCK" } });
    expect(batch.status).toBe("COMPLETED");
  });

  describe("PrismaLedgerStore", () => {
    const ledger = new PrismaLedgerStore(prisma);
    const entry = (lastSequencer: string) => ({ s3Key: "b:k", lastSequencer, eTag: `e${lastSequencer}`, status: "COMPLETED" });

    it("only moves the watermark for the caller that saw its current value", async () => {
      expect(await ledger.get("b:k")).toBeNull();
      expect(await ledger.advance(entry("1"), null)).toBe(true);
      expect(await ledger.advance(entry("2"), null)).toBe(false);
      expect(await ledger.advance(entry("3"), "1")).toBe(true);
      expect(await ledger.advance(entry("4"), "1")).toBe(false);
      expect(await ledger.get("b:k")).toEqual(entry("3"));
    });
  });

  it("a worker that lost its lease cannot overwrite the finished result", async () => {
    await idempotency.acquire("k3", 60_000);
    await idempotency.complete("k3", { winner: true });
    await idempotency.complete("k3", { winner: false });
    await idempotency.fail("k3", "late failure");
    expect(await idempotency.acquire("k3", 60_000)).toEqual({ state: "COMPLETED", responseData: { winner: true } });
  });
});
