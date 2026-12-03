import { appendFileSync, closeSync, createReadStream, openSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import { dirname } from "node:path";
import { createInterface } from "node:readline";
import type { Readable } from "node:stream";
import type { Logger } from "pino";
import type { HexString } from "polkadot-api";

export const isHex = (value: unknown): value is HexString =>
  typeof value === "string" && /^0x([0-9a-f]{2})*$/i.test(value);

const parseRecord = <R>(
  line: string,
  isRecord: (value: unknown) => value is R
) => {
  try {
    const parsed: unknown = JSON.parse(line);
    return isRecord(parsed) ? parsed : null;
  } catch {
    return null;
  }
};

export const readRecords = async <R>(
  input: Readable,
  isRecord: (value: unknown) => value is R,
  records: R[]
) => {
  const lines = createInterface({
    input,
    crlfDelay: Infinity,
  });
  for await (const line of lines) {
    const record = line && parseRecord(line, isRecord);
    if (record) records.push(record);
  }
};

const isMissingFile = (error: unknown) =>
  (error as NodeJS.ErrnoException).code === "ENOENT";

export interface RecordFile<R> {
  records: R[];
  append(record: R): void;
  close(): void;
}

export const openRecordFile = async <R>(
  path: string,
  options: {
    name: string;
    isRecord: (value: unknown) => value is R;
    log: Logger;
  }
): Promise<RecordFile<R>> => {
  const { name, isRecord, log } = options;

  const records: R[] = [];
  try {
    await readRecords(createReadStream(path), isRecord, records);
  } catch (error) {
    if (!isMissingFile(error))
      log.warn({ path, error }, `could not read the ${name}`);
  }

  let file: number | undefined;
  try {
    await mkdir(dirname(path), { recursive: true });
    file = openSync(path, "a");
  } catch (error) {
    log.warn({ path, error }, `not writing the ${name}`);
  }

  const stopWriting = () => {
    const openFile = file;
    file = undefined;
    if (openFile !== undefined) closeSync(openFile);
  };

  return {
    records,
    append(record) {
      if (file === undefined) return;
      try {
        appendFileSync(file, `\n${JSON.stringify(record)}\n`);
      } catch (error) {
        log.warn({ path, error }, `stopped writing the ${name}`);
        stopWriting();
      }
    },
    close: stopWriting,
  };
};
