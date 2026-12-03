import { describe, expect, test } from "bun:test";
import { createJsCallback } from "./executor";

type HexString = `0x${string}`;

const prefix: HexString = `0x${"aa".repeat(32)}`;
const key = (suffix: string): HexString => `${prefix}${suffix}`;
const storedKeys = [key("01"), key("03"), key("05"), key("07")];

const storage = {
  code: new Uint8Array(),
  getValue: async () => null,
  getNextKey: async (prefix: HexString, after: HexString) =>
    storedKeys.find((k) => k.startsWith(prefix) && k > after) ?? null,
};

const walk = async (overlay: Record<HexString, HexString | null>) => {
  const callback = createJsCallback(storage, overlay);
  const walked: string[] = [];
  for (
    let next = await callback.getNextKey(prefix, prefix);
    next;
    next = await callback.getNextKey(prefix, next as HexString)
  )
    walked.push(next);
  return walked;
};

describe("runtime next key", () => {
  test("walks the stored keys", async () => {
    expect(await walk({})).toEqual(storedKeys);
  });

  test("merges keys set and deleted during the call", async () => {
    expect(
      await walk({
        [key("02")]: "0x00",
        [key("03")]: null,
        [key("05")]: null,
        [key("08")]: "0x00",
        [key("09")]: null,
      })
    ).toEqual([key("01"), key("02"), key("07"), key("08")]);
  });

  test("stops looking up deleted stored keys past a key set during the call", async () => {
    const lookups: HexString[] = [];
    const callback = createJsCallback(
      {
        ...storage,
        getNextKey: (prefix: HexString, after: HexString) => {
          lookups.push(after);
          return storage.getNextKey(prefix, after);
        },
      },
      {
        [key("00")]: "0x00",
        ...Object.fromEntries(storedKeys.map((stored) => [stored, null])),
      }
    );

    expect(await callback.getNextKey(prefix, prefix)).toBe(key("00"));
    expect(lookups).toEqual([prefix]);
  });
});
