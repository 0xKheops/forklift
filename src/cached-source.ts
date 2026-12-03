import { join } from "node:path";
import type { Logger } from "pino";
import { Binary, type HexString } from "polkadot-api";
import { mapObject } from "polkadot-api/utils";
import { createLogger } from "./logger";
import { isHex, openRecordFile } from "./record-file";
import type { Source } from "./source";

type CacheRecord =
  | { type: "value"; key: HexString; value: HexString | null }
  | {
      type: "descendants";
      prefix: HexString;
      entries: Record<HexString, HexString>;
    }
  | {
      type: "keysPage";
      prefix: HexString;
      startKey: HexString;
      count: number;
      keys: HexString[];
    };

interface CacheContents {
  values: Map<HexString, HexString | null>;
  descendants: Map<HexString, Record<HexString, HexString>>;
  keysPages: Map<string, HexString[]>;
}

const keysPageId = (prefix: HexString, startKey: HexString, count: number) =>
  `${prefix}:${startKey}:${count}`;

const addRecord = (contents: CacheContents, record: CacheRecord) => {
  switch (record.type) {
    case "value":
      return contents.values.set(record.key, record.value);
    case "descendants":
      return contents.descendants.set(record.prefix, record.entries);
    case "keysPage":
      return contents.keysPages.set(
        keysPageId(record.prefix, record.startKey, record.count),
        record.keys
      );
  }
};

const isHexRecord = (value: unknown) =>
  typeof value === "object" &&
  value !== null &&
  !Array.isArray(value) &&
  Object.entries(value).every(([key, entry]) => isHex(key) && isHex(entry));

const isCacheRecord = (record: unknown): record is CacheRecord => {
  if (typeof record !== "object" || record === null) return false;
  const fields = record as Record<string, unknown>;
  switch (fields.type) {
    case "value":
      return isHex(fields.key) && (fields.value === null || isHex(fields.value));
    case "descendants":
      return isHex(fields.prefix) && isHexRecord(fields.entries);
    case "keysPage":
      return (
        isHex(fields.prefix) &&
        isHex(fields.startKey) &&
        Number.isInteger(fields.count) &&
        Array.isArray(fields.keys) &&
        fields.keys.every(isHex)
      );
    default:
      return false;
  }
};

const openCacheFile = async (path: string, log: Logger) => {
  const file = await openRecordFile(path, {
    name: "source cache",
    isRecord: isCacheRecord,
    log,
  });
  const contents: CacheContents = {
    values: new Map(),
    descendants: new Map(),
    keysPages: new Map(),
  };
  file.records.forEach((record) => addRecord(contents, record));

  return {
    contents,
    loaded: file.records.length,
    append(record: CacheRecord) {
      addRecord(contents, record);
      file.append(record);
    },
    close: file.close,
  };
};

const toHex = (value: Uint8Array | null) => value && Binary.toHex(value);
const fromHex = (value: HexString | null) => value && Binary.fromHex(value);

export const cachedSource = (
  source: Source,
  options: { dir: string; logger?: Logger }
): Source => {
  const log = (options.logger ?? createLogger()).child({
    module: "cached-source",
  });

  let cacheFile: ReturnType<typeof openCacheFile> | undefined;
  const getCache = () =>
    (cacheFile ??= source.block.then(async ({ blockHash }) => {
      const path = join(options.dir, `${blockHash}.ndjson`);
      const cache = await openCacheFile(path, log);
      log.info({ path, records: cache.loaded }, "loaded source cache");
      return cache;
    }));

  const { getKeysPage } = source;

  return {
    ...source,

    async getStorage(key) {
      const cache = await getCache();
      const cached = cache.contents.values.get(key);
      if (cached !== undefined) return fromHex(cached);

      const value = await source.getStorage(key);
      cache.append({ type: "value", key, value: toHex(value) });
      return value;
    },

    async getStorageBatch(keys) {
      const cache = await getCache();
      const missing = [
        ...new Set(keys.filter((key) => !cache.contents.values.has(key))),
      ];
      if (missing.length) {
        const values = await source.getStorageBatch(missing);
        missing.forEach((key, i) =>
          cache.append({ type: "value", key, value: toHex(values[i]!) })
        );
      }
      return keys.map((key) => fromHex(cache.contents.values.get(key) ?? null));
    },

    async getStorageDescendants(prefix) {
      const cache = await getCache();
      const cached = cache.contents.descendants.get(prefix);
      if (cached) return mapObject(cached, (value) => Binary.fromHex(value));

      const descendants = await source.getStorageDescendants(prefix);
      cache.append({
        type: "descendants",
        prefix,
        entries: mapObject(descendants, (value) => Binary.toHex(value)),
      });
      return descendants;
    },

    ...(getKeysPage && {
      async getKeysPage(prefix, startKey, count) {
        const cache = await getCache();
        const cached = cache.contents.keysPages.get(
          keysPageId(prefix, startKey, count)
        );
        if (cached) return cached;

        const keys = await getKeysPage.call(source, prefix, startKey, count);
        cache.append({ type: "keysPage", prefix, startKey, count, keys });
        return keys;
      },
    }),

    destroy() {
      cacheFile?.then(
        (cache) => cache.close(),
        () => undefined
      );
      source.destroy();
    },
  };
};
