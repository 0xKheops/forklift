import type { Logger } from "pino";
import type { HexString } from "polkadot-api";
import { createLogger } from "./logger";
import { mapConcurrently } from "./map-concurrently";
import { isHex, openRecordFile } from "./record-file";
import type { Source } from "./source";

type ReadRecord =
  | { type: "value"; key: HexString }
  | { type: "keysPage"; prefix: HexString; startKey: HexString; count: number };

type KeysPageRecord = Extract<ReadRecord, { type: "keysPage" }>;

interface Prefetched {
  values: Promise<Map<HexString, Uint8Array | null>>;
  keysPages: Promise<Map<string, HexString[]>>;
}

const KEYS_PAGE_CONCURRENCY = 16;

const isReadRecord = (record: unknown): record is ReadRecord => {
  if (typeof record !== "object" || record === null) return false;
  const fields = record as Record<string, unknown>;
  switch (fields.type) {
    case "value":
      return isHex(fields.key);
    case "keysPage":
      return (
        isHex(fields.prefix) &&
        isHex(fields.startKey) &&
        Number.isInteger(fields.count)
      );
    default:
      return false;
  }
};

const keysPageId = ({
  prefix,
  startKey,
  count,
}: Omit<KeysPageRecord, "type">) => `${prefix}:${startKey}:${count}`;

const recordId = (record: ReadRecord) =>
  record.type === "value" ? record.key : keysPageId(record);

export const prefetchedSource = (
  source: Source,
  options: { file: string; logger?: Logger }
): Source => {
  const log = (options.logger ?? createLogger()).child({
    module: "prefetched-source",
  });
  const { getKeysPage } = source;

  const prefetch = (records: ReadRecord[]): Prefetched => {
    const keys = records.flatMap((record) =>
      record.type === "value" ? [record.key] : []
    );
    const pages = getKeysPage
      ? records.filter((record) => record.type === "keysPage")
      : [];
    const started = performance.now();

    const values = source.getStorageBatch(keys).then(
      (values) => new Map(keys.map((key, i) => [key, values[i]!])),
      (error) => {
        log.warn({ error }, "could not prefetch the listed values");
        return new Map<HexString, Uint8Array | null>();
      }
    );
    const keysPages = mapConcurrently(pages, KEYS_PAGE_CONCURRENCY, (page) =>
      getKeysPage!
        .call(source, page.prefix, page.startKey, page.count)
        .then((keys) => [keysPageId(page), keys] as const)
    ).then(
      (pages) => new Map(pages),
      (error) => {
        log.warn({ error }, "could not prefetch the listed key pages");
        return new Map<string, HexString[]>();
      }
    );

    Promise.all([values, keysPages]).then(([values, keysPages]) =>
      log.info(
        {
          values: values.size,
          keysPages: keysPages.size,
          ms: Math.round(performance.now() - started),
        },
        "prefetched the read list"
      )
    );
    return { values, keysPages };
  };

  const readList = source.block.then(async () => {
    const file = await openRecordFile(options.file, {
      name: "read list",
      isRecord: isReadRecord,
      log,
    });
    const records = [
      ...new Map(
        file.records.map((record) => [recordId(record), record])
      ).values(),
    ];
    log.info({ path: options.file, reads: records.length }, "loaded read list");
    const listed = new Set(records.map(recordId));
    const recorded = new Set(listed);
    return {
      listed,
      prefetched: prefetch(records),
      record(record: ReadRecord) {
        const id = recordId(record);
        if (recorded.has(id)) return;
        recorded.add(id);
        file.append(record);
      },
      close: file.close,
    };
  });
  readList.catch(() => undefined);

  const prefetchedValue = async (key: HexString) => {
    const { listed, prefetched } = await readList;
    return listed.has(key) ? (await prefetched.values).get(key) : undefined;
  };

  return {
    ...source,

    async getStorage(key) {
      const prefetched = await prefetchedValue(key);
      if (prefetched !== undefined) return prefetched;

      const value = await source.getStorage(key);
      (await readList).record({ type: "value", key });
      return value;
    },

    async getStorageBatch(keys) {
      const prefetched = await Promise.all(keys.map(prefetchedValue));
      const missing = [
        ...new Set(keys.filter((_, i) => prefetched[i] === undefined)),
      ];
      if (!missing.length) return prefetched as (Uint8Array | null)[];

      const values = await source.getStorageBatch(missing);
      const { record } = await readList;
      missing.forEach((key) => record({ type: "value", key }));
      const read = new Map(missing.map((key, i) => [key, values[i]!]));
      return keys.map((key, i) =>
        prefetched[i] === undefined ? read.get(key)! : prefetched[i]
      );
    },

    ...(getKeysPage && {
      async getKeysPage(prefix, startKey, count) {
        const id = keysPageId({ prefix, startKey, count });
        const { listed, prefetched, record } = await readList;
        const cached = listed.has(id)
          ? (await prefetched.keysPages).get(id)
          : undefined;
        if (cached) return cached;

        const keys = await getKeysPage.call(source, prefix, startKey, count);
        record({ type: "keysPage", prefix, startKey, count });
        return keys;
      },
    }),

    destroy() {
      readList.then(
        (list) => list.close(),
        () => undefined
      );
      source.destroy();
    },
  };
};
