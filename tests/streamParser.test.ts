import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import { parseIngestionPayload, type StreamLimits } from "../src/ingestion/streamParser";
import { ingestionPayloadSchema } from "../src/ingestion/validator";
import { PayloadValidationError } from "../src/shared/errors";

const sample = (sampleCode = "S-1", over: object = {}) => ({ sampleCode, assayType: "PCR", results: { ct: 21.5 }, ...over });
const doc = (over: object = {}) => ({
  batchNumber: "BATCH-1",
  sourceInstrument: "HPLC-7",
  timestamp: "2026-11-09T12:00:00Z",
  samples: [sample()],
  ...over,
});

const parse = (body: unknown, limits?: StreamLimits) => {
  const text = typeof body === "string" ? body : JSON.stringify(body);
  const chunks = text.match(/[\s\S]{1,7}/g) ?? [];
  return parseIngestionPayload(Readable.from(chunks), limits);
};

const rejection = async (body: unknown, limits?: StreamLimits): Promise<PayloadValidationError> => {
  const err: unknown = await parse(body, limits).then(
    () => new Error("expected a rejection"),
    (e: unknown) => e,
  );
  expect(err).toBeInstanceOf(PayloadValidationError);
  return err as PayloadValidationError;
};

describe("parseIngestionPayload", () => {
  it("parses nested results, trims text and accepts keys in any order", async () => {
    const results = { ct: 21.5, ok: true, note: null, curve: [1, [2, { x: "y" }]] };
    const { samples, ...header } = doc({ sourceInstrument: "  HPLC-7 " });
    const parsed = await parse({ samples: [{ ...samples[0], sampleCode: " S-1 ", results }], ...header });

    expect(parsed).toEqual({
      batchNumber: "BATCH-1",
      sourceInstrument: "HPLC-7",
      timestamp: "2026-11-09T12:00:00Z",
      samples: [{ sampleCode: "S-1", assayType: "PCR", results }],
    });
  });

  const invalid: [string, unknown][] = [
    ["a root array", [doc()]],
    ["samples that are not an array", doc({ samples: { a: 1 } })],
    ["null samples", doc({ samples: null })],
    ["empty samples", doc({ samples: [] })],
    ["missing samples", doc({ samples: undefined })],
    ["an unknown header field", doc({ operator: "x" })],
    ["a missing timestamp", doc({ timestamp: undefined })],
    ["a timestamp without an offset", doc({ timestamp: "2026-11-09T12:00:00" })],
    ["a batch number with a path in it", doc({ batchNumber: "../../etc" })],
    ["a blank sample code", doc({ samples: [sample("  ")] })],
    ["an unknown sample field", doc({ samples: [sample("S-1", { extra: 1 })] })],
    ["results that are not an object", doc({ samples: [sample("S-1", { results: [1] })] })],
    ["a sample that is not an object", doc({ samples: [42] })],
  ];
  it.each(invalid)("rejects %s, like the full-document schema", async (_name, body) => {
    expect((await rejection(body)).code).toBe("SCHEMA_VIOLATION");
    expect(ingestionPayloadSchema.safeParse(body).success).toBe(false);
  });

  const full = JSON.stringify(doc());
  it.each([
    ["the header", full.replace('"batchNumber":"BATCH-1"', '"__proto__":{"batchNumber":"BATCH-1"}')],
    ["a sample", full.replace('"sampleCode":"S-1"', '"__proto__":{"sampleCode":"S-1"}')],
  ])("does not take fields from a __proto__ key in %s", async (_name, body) => {
    const err = await rejection(body);
    expect(err.code).toBe("SCHEMA_VIOLATION");
    expect(err.message).toContain("__proto__");
  });

  it.each(["2026-11-09T12:00Z", "2026-11-09T12:00:00.123456Z", "2026-11-09T12:00:00+05:30", "2026-11-09T12:00+0530"])(
    "accepts the timestamp %s unchanged",
    async (timestamp) => {
      expect((await parse(doc({ timestamp }))).timestamp).toBe(timestamp);
    },
  );

  it.each(["2026-02-30T12:00:00Z", "2026-11-09T25:00Z", "2026-11-09", "2026-11-09T12:00:00+05"])(
    "rejects the timestamp %s",
    async (timestamp) => {
      expect((await rejection(doc({ timestamp }))).code).toBe("SCHEMA_VIOLATION");
    },
  );

  it("rejects duplicate codes that differ only by whitespace, like the full-document schema", async () => {
    const body = doc({ samples: [sample("S-1"), sample(" S-1")] });
    expect((await rejection(body)).code).toBe("DUPLICATE_SAMPLE");
    expect(ingestionPayloadSchema.safeParse(body).success).toBe(false);
  });

  it("names the failing sample and field", async () => {
    const err = await rejection(doc({ samples: [sample("S-1"), sample("S-2", { assayType: "" })] }));
    expect(err.message).toMatch(/samples\[1\].*assayType/);
  });

  it("reports the batch number only once a valid one has been read", async () => {
    expect((await rejection(doc({ samples: [42] }))).batchNumber).toBe("BATCH-1");
    expect((await rejection(doc({ batchNumber: "!", samples: [42] }))).batchNumber).toBeUndefined();
    const { batchNumber, ...rest } = doc({ samples: [42] });
    expect((await rejection({ ...rest, batchNumber })).batchNumber).toBeUndefined();
  });

  it("accepts a payload exactly at the limits and rejects one past them", async () => {
    const body = doc({ samples: [sample("S-1"), sample("S-2")] });
    const maxBytes = Buffer.byteLength(JSON.stringify(body));

    expect((await parse(body, { maxBytes, maxSamples: 2 })).samples).toHaveLength(2);
    expect((await rejection(body, { maxBytes: maxBytes - 1, maxSamples: 2 })).code).toBe("PAYLOAD_TOO_LARGE");
    expect((await rejection(body, { maxBytes, maxSamples: 1 })).code).toBe("PAYLOAD_TOO_LARGE");
  });

  it("stops reading the source once the byte limit is passed", async () => {
    let produced = 0;
    const source = Readable.from(
      (function* () {
        yield '{"samples":[';
        for (; produced < 100_000; produced++) yield `${JSON.stringify(sample(`S-${produced}`))},`;
      })(),
    );
    await expect(parseIngestionPayload(source, { maxBytes: 1_000, maxSamples: 1e6 })).rejects.toThrow(/exceeds 1000 bytes/);
    expect(produced).toBeLessThan(1_000);
    expect(source.destroyed).toBe(true);
  });

  it.each([
    ["an empty body", ""],
    ["a body cut off inside a sample", full.slice(0, -8)],
    ["a body missing only its closing brace", full.slice(0, -1)],
    ["text after the document", `${full}garbage`],
    ["a second document", full + full],
  ])("rejects %s", async (_name, body) => {
    await rejection(body);
  });
});
