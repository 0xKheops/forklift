import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { appendFile, mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import { Binary, type HexString } from "polkadot-api";
import { cachedSource } from "./cached-source";
import type { Source } from "./source";

const storage: Record<HexString, HexString> = {
  "0xaa01": "0x01",
  "0xaa02": "0x02",
  "0xaa03": "0x03",
  "0xbb01": "0x04",
};

const fakeSource = (blockHash: HexString) => {
  const requests: string[] = [];
  const read = (key: HexString) => {
    const value = storage[key];
    return value ? Binary.fromHex(value) : null;
  };
  const source: Source = {
    block: Promise.resolve({
      blockHash,
      header: {} as never,
      body: [],
    }),
    async getStorage(key) {
      requests.push(`value ${key}`);
      return read(key);
    },
    async getStorageBatch(keys) {
      requests.push(`batch ${keys.join(",")}`);
      return keys.map(read);
    },
    async getStorageDescendants(prefix) {
      requests.push(`descendants ${prefix}`);
      return Object.fromEntries(
        Object.keys(storage)
          .filter((key) => key.startsWith(prefix))
          .map((key) => [key, read(key as HexString)!])
      );
    },
    async getKeysPage(prefix, startKey, count) {
      requests.push(`keys ${prefix} ${startKey} ${count}`);
      return (Object.keys(storage) as HexString[])
        .filter((key) => key.startsWith(prefix) && key > startKey)
        .slice(0, count);
    },
    getChainSpecData: async () => ({}) as never,
    destroy() {},
  };
  return { source, requests };
};

const hex = (value: Uint8Array | null) => value && Binary.toHex(value);

const readEverything = async (source: Source) => ({
  value: hex(await source.getStorage("0xaa01")),
  missing: hex(await source.getStorage("0xcc")),
  batch: (await source.getStorageBatch(["0xaa02", "0xcc", "0xaa01"])).map(hex),
  descendants: Object.keys(await source.getStorageDescendants("0xaa")),
  keys: await source.getKeysPage!("0xaa", "0xaa01", 10),
});

const expectedReads = {
  value: "0x01",
  missing: null,
  batch: ["0x02", null, "0x01"],
  descendants: ["0xaa01", "0xaa02", "0xaa03"],
  keys: ["0xaa02", "0xaa03"],
};

let dir: string;
beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), "forklift-cache-"));
});
afterEach(() => rm(dir, { recursive: true, force: true }));

const logger = pino({ level: "silent" });

describe("cachedSource", () => {
  test("serves repeated reads without the source", async () => {
    const { source, requests } = fakeSource("0x01");
    const cached = cachedSource(source, { dir, logger });

    expect(await readEverything(cached)).toEqual(expectedReads);
    const firstRequests = [...requests];
    expect(await readEverything(cached)).toEqual(expectedReads);

    expect(requests).toEqual(firstRequests);
    expect(firstRequests).toEqual([
      "value 0xaa01",
      "value 0xcc",
      "batch 0xaa02",
      "descendants 0xaa",
      "keys 0xaa 0xaa01 10",
    ]);
  });

  test("a new instance reads the cache left by a previous one", async () => {
    const first = cachedSource(fakeSource("0x01").source, { dir, logger });
    await readEverything(first);
    first.destroy();

    const { source, requests } = fakeSource("0x01");
    expect(await readEverything(cachedSource(source, { dir, logger }))).toEqual(
      expectedReads
    );
    expect(requests).toEqual([]);
  });

  test("ignores a truncated last line and keeps appending", async () => {
    const first = cachedSource(fakeSource("0x01").source, { dir, logger });
    await first.getStorage("0xaa01");
    first.destroy();
    const [file] = await readdir(dir);
    await appendFile(join(dir, file!), '{"type":"value","key":"0xaa0');

    const second = cachedSource(fakeSource("0x01").source, { dir, logger });
    expect(hex(await second.getStorage("0xaa02"))).toBe("0x02");
    second.destroy();

    const { source, requests } = fakeSource("0x01");
    const third = cachedSource(source, { dir, logger });
    expect(hex(await third.getStorage("0xaa01"))).toBe("0x01");
    expect(hex(await third.getStorage("0xaa02"))).toBe("0x02");
    expect(requests).toEqual([]);
  });

  test("keeps a record appended after another writer left a torn line", async () => {
    const first = cachedSource(fakeSource("0x01").source, { dir, logger });
    await first.getStorage("0xaa01");
    const [file] = await readdir(dir);
    await appendFile(join(dir, file!), '{"type":"value","key":"0xaa0');
    await first.getStorage("0xaa02");
    first.destroy();

    const { source, requests } = fakeSource("0x01");
    const second = cachedSource(source, { dir, logger });
    expect(hex(await second.getStorage("0xaa01"))).toBe("0x01");
    expect(hex(await second.getStorage("0xaa02"))).toBe("0x02");
    expect(requests).toEqual([]);
  });

  test("keeps every result when many reads land at once", async () => {
    const keys = Object.keys(storage) as HexString[];
    const first = cachedSource(fakeSource("0x01").source, { dir, logger });
    await Promise.all(keys.map((key) => first.getStorage(key)));
    first.destroy();

    const { source, requests } = fakeSource("0x01");
    const second = cachedSource(source, { dir, logger });
    const values = await Promise.all(keys.map((key) => second.getStorage(key)));
    expect(values.map(hex)).toEqual(Object.values(storage));
    expect(requests).toEqual([]);
  });

  test("does not reuse reads from another block", async () => {
    const first = cachedSource(fakeSource("0x01").source, { dir, logger });
    await readEverything(first);
    first.destroy();

    const { source, requests } = fakeSource("0x02");
    await readEverything(cachedSource(source, { dir, logger }));
    expect(requests).toHaveLength(5);
  });

  test("passes through a source that can't list keys", async () => {
    const { getKeysPage, ...source } = fakeSource("0x01").source;
    expect(cachedSource(source, { dir, logger }).getKeysPage).toBeUndefined();
  });
});
