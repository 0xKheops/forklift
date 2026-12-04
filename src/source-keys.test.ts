import { describe, expect, test } from "bun:test";
import type { HexString } from "polkadot-api";
import { createSourceKeys, KEYS_PAGE_SIZE } from "./source-keys";

const prefix: HexString = "0xaa";
const keys = Array.from(
  { length: KEYS_PAGE_SIZE * 2 + 10 },
  (_, i): HexString => `0xaa${i.toString(16).padStart(4, "0")}`
);

const countingSource = (failingRequests = 0) => {
  const requests: HexString[] = [];
  const getKeysPage = async (
    prefix: HexString,
    startKey: HexString,
    count: number
  ) => {
    requests.push(startKey);
    if (requests.length <= failingRequests)
      throw new Error("Temporarily overloaded");
    return keys
      .filter((key) => key.startsWith(prefix) && key > startKey)
      .slice(0, count);
  };
  return { requests, sourceKeys: createSourceKeys(getKeysPage) };
};

describe("createSourceKeys", () => {
  test("walks every key with one request per page", async () => {
    const { requests, sourceKeys } = countingSource();

    const walked: HexString[] = [];
    for (
      let key = await sourceKeys.nextKey(prefix, prefix);
      key;
      key = await sourceKeys.nextKey(prefix, key)
    )
      walked.push(key);

    expect(walked).toEqual(keys);
    expect(requests).toEqual([
      prefix,
      keys[KEYS_PAGE_SIZE - 1]!,
      keys[KEYS_PAGE_SIZE * 2 - 1]!,
    ]);
  });

  test("answers lookups inside a loaded page without a request", async () => {
    const { requests, sourceKeys } = countingSource();
    await sourceKeys.nextKey(prefix, prefix);

    expect(await sourceKeys.nextKey(prefix, keys[500]!)).toBe(keys[501]!);
    expect(await sourceKeys.nextKey(prefix, "0xaa01f3ff")).toBe(keys[500]!);
    expect(requests).toEqual([prefix]);
  });

  test("shares one request between concurrent lookups", async () => {
    const { requests, sourceKeys } = countingSource();

    const results = await Promise.all([
      sourceKeys.nextKey(prefix, prefix),
      sourceKeys.nextKey(prefix, prefix),
    ]);

    expect(results).toEqual([keys[0]!, keys[0]!]);
    expect(requests).toEqual([prefix]);
  });

  test("requests a page again after the request for it failed", async () => {
    const { requests, sourceKeys } = countingSource(1);

    await expect(sourceKeys.nextKey(prefix, prefix)).rejects.toThrow(
      "Temporarily overloaded"
    );
    expect(await sourceKeys.nextKey(prefix, prefix)).toBe(keys[0]!);
    expect(requests).toEqual([prefix, prefix]);
  });

  test("lists every key of a prefix with the pages a walk loaded", async () => {
    const { requests, sourceKeys } = countingSource();
    await sourceKeys.nextKey(prefix, prefix);

    expect(await sourceKeys.keysUnder(prefix, keys.length + 1)).toEqual(keys);
    expect(requests).toEqual([
      prefix,
      keys[KEYS_PAGE_SIZE - 1]!,
      keys[KEYS_PAGE_SIZE * 2 - 1]!,
    ]);
  });

  test("stops listing a prefix once it passes the key limit", async () => {
    const { requests, sourceKeys } = countingSource();

    expect(await sourceKeys.keysUnder(prefix, KEYS_PAGE_SIZE)).toBeNull();
    expect(requests).toEqual([prefix]);
  });

  test("stops listing at the key limit when a page a walk loaded ends the prefix", async () => {
    const { sourceKeys } = countingSource();
    await sourceKeys.nextKey(prefix, keys[KEYS_PAGE_SIZE / 2]!);

    expect(await sourceKeys.keysUnder(prefix, KEYS_PAGE_SIZE * 2)).toBeNull();
  });

  test("walks a large prefix in linear time", async () => {
    const largeKeys = Array.from(
      { length: 400_000 },
      (_, i): HexString => `0xaa${i.toString(16).padStart(8, "0")}`
    );
    const indexOf = (key: HexString) => parseInt(key.slice(4), 16);
    const sourceKeys = createSourceKeys(async (_prefix, startKey, count) => {
      const start = startKey === prefix ? 0 : indexOf(startKey) + 1;
      return largeKeys.slice(start, start + count);
    });

    const startedAt = performance.now();
    let walked = 0;
    for (
      let key = await sourceKeys.nextKey(prefix, prefix);
      key;
      key = await sourceKeys.nextKey(prefix, key)
    )
      walked++;

    expect(walked).toBe(largeKeys.length);
    expect(performance.now() - startedAt).toBeLessThan(1000);
  });
});
