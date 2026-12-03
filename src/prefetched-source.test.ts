import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import pino from "pino";
import { Binary, type HexString } from "polkadot-api";
import { prefetchedSource } from "./prefetched-source";
import type { Source } from "./source";

const storage: Record<HexString, HexString> = {
  "0xaa01": "0x01",
  "0xaa02": "0x02",
  "0xaa03": "0x03",
  "0xbb01": "0x04",
};

const fakeSource = () => {
  const requests: string[] = [];
  const read = (key: HexString) => {
    const value = storage[key];
    return value ? Binary.fromHex(value) : null;
  };
  const source: Source = {
    block: Promise.resolve({
      blockHash: "0x01",
      header: {} as never,
      body: [],
    }),
    async getStorage(key) {
      requests.push(`value ${key}`);
      return read(key);
    },
    async getStorageBatch(keys) {
      if (keys.length) requests.push(`batch ${keys.join(",")}`);
      return keys.map(read);
    },
    async getStorageDescendants(prefix) {
      requests.push(`descendants ${prefix}`);
      return {};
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

const readSome = async (source: Source) => ({
  value: hex(await source.getStorage("0xaa01")),
  missing: hex(await source.getStorage("0xcc")),
  batch: (await source.getStorageBatch(["0xaa02", "0xcc", "0xaa01"])).map(hex),
  keys: await source.getKeysPage!("0xaa", "0xaa01", 10),
});

const expectedReads = {
  value: "0x01",
  missing: null,
  batch: ["0x02", null, "0x01"],
  keys: ["0xaa02", "0xaa03"],
};

const listLines = async (file: string) =>
  (await readFile(file, "utf8"))
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line));

let dir: string;
let file: string;
beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), "forklift-prefetch-"));
  file = join(dir, "reads.ndjson");
});
afterEach(() => rm(dir, { recursive: true, force: true }));

const logger = pino({ level: "silent" });

describe("prefetchedSource", () => {
  test("lists each read once, keys only", async () => {
    const prefetched = prefetchedSource(fakeSource().source, { file, logger });

    expect(await readSome(prefetched)).toEqual(expectedReads);
    expect(await readSome(prefetched)).toEqual(expectedReads);
    await prefetched.getStorageDescendants("0xaa");
    prefetched.destroy();

    expect(await listLines(file)).toEqual([
      { type: "value", key: "0xaa01" },
      { type: "value", key: "0xcc" },
      { type: "value", key: "0xaa02" },
      { type: "keysPage", prefix: "0xaa", startKey: "0xaa01", count: 10 },
    ]);
  });

  test("prefetches the listed reads in bulk and serves them from memory", async () => {
    const first = prefetchedSource(fakeSource().source, { file, logger });
    await readSome(first);
    first.destroy();

    const { source, requests } = fakeSource();
    const second = prefetchedSource(source, { file, logger });

    expect(await readSome(second)).toEqual(expectedReads);
    expect(requests).toEqual([
      "batch 0xaa01,0xcc,0xaa02",
      "keys 0xaa 0xaa01 10",
    ]);
  });

  test("reads the listed keys from the source at every start", async () => {
    await writeFile(file, '{"type":"value","key":"0xaa01"}\n');
    const { source, requests } = fakeSource();
    storage["0xaa01"] = "0x09";
    try {
      const prefetched = prefetchedSource(source, { file, logger });
      expect(hex(await prefetched.getStorage("0xaa01"))).toBe("0x09");
      expect(requests).toEqual(["batch 0xaa01"]);
    } finally {
      storage["0xaa01"] = "0x01";
    }
  });

  test("holds listed reads until the prefetch lands", async () => {
    await writeFile(file, '{"type":"value","key":"0xaa01"}\n');
    const { source, requests } = fakeSource();
    const { getStorageBatch } = source;
    const released = Promise.withResolvers<void>();
    source.getStorageBatch = async (keys) => {
      await released.promise;
      return getStorageBatch(keys);
    };
    const prefetched = prefetchedSource(source, { file, logger });

    const listedRead = prefetched.getStorage("0xaa01");
    expect(hex(await prefetched.getStorage("0xaa02"))).toBe("0x02");
    released.resolve();

    expect(hex(await listedRead)).toBe("0x01");
    expect(requests).toEqual(["value 0xaa02", "batch 0xaa01"]);
  });

  test("passes reads through when the prefetch fails", async () => {
    await writeFile(
      file,
      [
        '{"type":"value","key":"0xaa01"}',
        '{"type":"keysPage","prefix":"0xaa","startKey":"0xaa01","count":10}',
      ].join("\n")
    );
    const { source, requests } = fakeSource();
    const { getStorageBatch, getKeysPage } = source;
    let failing = true;
    source.getStorageBatch = async (keys) => {
      if (failing) throw new Error("remote gone");
      return getStorageBatch(keys);
    };
    source.getKeysPage = async (prefix, startKey, count) => {
      if (failing) throw new Error("remote gone");
      return getKeysPage!(prefix, startKey, count);
    };
    const prefetched = prefetchedSource(source, { file, logger });
    await prefetched.getStorage("0xbb01");
    failing = false;

    expect(hex(await prefetched.getStorage("0xaa01"))).toBe("0x01");
    expect(await prefetched.getKeysPage!("0xaa", "0xaa01", 10)).toEqual([
      "0xaa02",
      "0xaa03",
    ]);
    expect(requests).toEqual([
      "value 0xbb01",
      "value 0xaa01",
      "keys 0xaa 0xaa01 10",
    ]);
    prefetched.destroy();
    expect(await listLines(file)).toHaveLength(3);
  });

  test("serves the keys of every answered request while another request fails or stalls", async () => {
    const listed = Array.from(
      { length: 450 },
      (_, i): HexString => `0xdd${i.toString(16).padStart(4, "0")}`
    );
    await writeFile(
      file,
      listed.map((key) => JSON.stringify({ type: "value", key })).join("\n")
    );
    const { source, requests } = fakeSource();
    const { getStorageBatch } = source;
    source.getStorageBatch = (keys) =>
      keys.includes(listed[200]!)
        ? new Promise(() => {})
        : keys.includes(listed[400]!)
          ? Promise.reject(new Error("remote gone"))
          : getStorageBatch(keys);
    const prefetched = prefetchedSource(source, { file, logger });

    expect(await prefetched.getStorage(listed[0]!)).toBeNull();
    expect(await prefetched.getStorage(listed[199]!)).toBeNull();
    expect(await prefetched.getStorage(listed[449]!)).toBeNull();
    expect(requests.filter((request) => request.startsWith("value"))).toEqual([
      `value ${listed[449]}`,
    ]);
    prefetched.destroy();
  }, 1000);

  test("passes reads through when the source throws as the prefetch calls it", async () => {
    await writeFile(
      file,
      [
        '{"type":"value","key":"0xaa01"}',
        '{"type":"keysPage","prefix":"0xaa","startKey":"0xaa01","count":10}',
      ].join("\n")
    );
    const { source } = fakeSource();
    const { getStorageBatch, getKeysPage } = source;
    let throwing = true;
    source.getStorageBatch = (keys) => {
      if (throwing) throw new Error("not connected");
      return getStorageBatch(keys);
    };
    source.getKeysPage = (prefix, startKey, count) => {
      if (throwing) throw new Error("not connected");
      return getKeysPage!(prefix, startKey, count);
    };
    const prefetched = prefetchedSource(source, { file, logger });
    await prefetched.getStorage("0xbb01");
    throwing = false;

    expect(hex(await prefetched.getStorage("0xaa01"))).toBe("0x01");
    expect(await prefetched.getKeysPage!("0xaa", "0xaa01", 10)).toEqual([
      "0xaa02",
      "0xaa03",
    ]);
    prefetched.destroy();
  }, 1000);

  test("skips list lines that aren't reads", async () => {
    await writeFile(
      file,
      [
        '{"type":"value","key":"0xaa01"}',
        '{"type":"value"}',
        '{"type":"value","key":"0xzz"}',
        '{"type":"keysPage","prefix":"0xaa","startKey":"0xaa01"}',
        '{"type":"descendants","prefix":"0xaa"}',
        '{"type":"value","key":"0xaa0',
      ].join("\n")
    );
    const { source, requests } = fakeSource();
    await prefetchedSource(source, { file, logger }).getStorage("0xaa01");

    expect(requests).toEqual(["batch 0xaa01"]);
  });

  test("prefetches a list it can't write", async () => {
    const notADirectory = join(dir, "list");
    await writeFile(notADirectory, "");
    const { source, requests } = fakeSource();
    const prefetched = prefetchedSource(source, {
      file: join(notADirectory, "reads.ndjson"),
      logger,
    });

    expect(await readSome(prefetched)).toEqual(expectedReads);
    expect(requests).toHaveLength(4);
  });

  test("passes through a source that can't list keys", async () => {
    const { getKeysPage, ...source } = fakeSource().source;
    expect(
      prefetchedSource(source, { file, logger }).getKeysPage
    ).toBeUndefined();
  });
});
