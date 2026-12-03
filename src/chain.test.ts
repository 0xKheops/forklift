import { describe, expect, test } from "bun:test";
import pino from "pino";
import { Binary, type HexString } from "polkadot-api";
import { firstValueFrom } from "rxjs";
import { createChain } from "./chain";
import type { Executor, RuntimeVersion } from "./executor/interface";
import type { Source } from "./source";

const mapPrefix: HexString = `0x${"aa".repeat(32)}`;
const otherPrefix: HexString = `0x${"bb".repeat(32)}`;
const mapKey = (i: number): HexString =>
  `${mapPrefix}${i.toString(16).padStart(8, "0")}`;
const mapKeys = Array.from({ length: 5 }, (_, i) => mapKey(i * 2));

const memorySource = () => {
  const storage = new Map<HexString, Uint8Array>([
    ["0x3a636f6465", new Uint8Array([0])],
    ...mapKeys.map((key) => [key, Binary.fromText(key)] as const),
    [`${otherPrefix}00`, new Uint8Array([1])],
  ]);
  const sortedKeys = [...storage.keys()].sort();
  const keysUnder = (prefix: HexString) =>
    sortedKeys.filter((key) => key.startsWith(prefix));

  const source: Source = {
    block: Promise.resolve({
      blockHash: `0x${"11".repeat(32)}`,
      header: {
        parentHash: `0x${"00".repeat(32)}`,
        number: 1,
        stateRoot: `0x${"00".repeat(32)}`,
        extrinsicRoot: `0x${"00".repeat(32)}`,
        digests: [],
      },
      body: [],
    }),
    getStorage: async (key) => storage.get(key) ?? null,
    getStorageBatch: async (keys) => keys.map((key) => storage.get(key) ?? null),
    getStorageDescendants: async (prefix) =>
      Object.fromEntries(
        keysUnder(prefix).map((key) => [key, storage.get(key)!])
      ),
    getChainSpecData: () => new Promise(() => {}),
    destroy: () => {},
  };
  return source;
};

const idleExecutor: Executor = {
  getRuntimeVersion: async () => ({}) as RuntimeVersion,
  runRuntimeCall: () => new Promise(() => {}),
  createProof: () => new Promise(() => {}),
  decodeProof: () => new Promise(() => {}),
};

const forkOf = async () => {
  const source = memorySource();
  const chain = createChain(source, idleExecutor, pino({ level: "silent" }));
  const hash = await firstValueFrom(chain.finalized$);
  return { chain, hash };
};

describe("chain.getStorageDescendants", () => {
  test("keeps the changes set on the initial block", async () => {
    const { chain, hash } = await forkOf();
    chain.setStorage(hash, {
      [mapKeys[0]!]: null,
      [mapKeys[1]!]: new Uint8Array([9]),
    });

    const descendants = await chain.getStorageDescendants(hash, mapPrefix);

    expect(Object.keys(descendants)).toEqual(mapKeys.slice(1));
    expect((await chain.getStorage(hash, mapKeys[0]!)).value).toBeNull();
    expect((await chain.getStorage(hash, mapKeys[1]!)).value).toEqual(
      new Uint8Array([9])
    );
  });
});
