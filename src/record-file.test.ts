import { expect, test } from "bun:test";
import { Readable } from "node:stream";
import { readRecords } from "./record-file";

const isRecord = (value: unknown): value is { id: number } =>
  typeof value === "object" && value !== null && "id" in value;

test("keeps the records read before the input fails midway", async () => {
  const input = new Readable({
    read() {
      this.push('{"id":1}\n{"id":2}\n');
      this.destroy(Object.assign(new Error("EIO"), { code: "EIO" }));
    },
  });
  const records: { id: number }[] = [];

  const failure = await readRecords(input, isRecord, records).then(
    () => null,
    (error: NodeJS.ErrnoException) => error.code
  );

  expect(failure).toBe("EIO");
  expect(records).toEqual([{ id: 1 }, { id: 2 }]);
});
