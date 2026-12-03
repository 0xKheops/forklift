import { blockHeader } from "@polkadot-api/substrate-bindings";
import { describe, expect, test } from "bun:test";
import pino from "pino";
import { Binary, type HexString } from "polkadot-api";
import { firstValueFrom } from "rxjs";
import { createChain, type Chain } from "./chain";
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

const relayMetadata = Binary.toHex(
  new Uint8Array(
    await Bun.file(
      new URL("../.papi/metadata/relay.scale", import.meta.url)
    ).arrayBuffer()
  )
);

const emptyBlockExecutor = (): Executor => {
  let header: HexString = "0x";
  const results: Record<string, HexString> = {
    Metadata_metadata_at_version: relayMetadata,
    AuraApi_slot_duration: "0xe02e000000000000",
    BlockBuilder_apply_extrinsic: "0x0000",
  };
  return {
    ...idleExecutor,
    runRuntimeCall: async ({ call, params }) => {
      if (call === "Core_initialize_block") header = params;
      return {
        result:
          call === "BlockBuilder_finalize_block"
            ? Binary.toHex(blockHeader.enc(blockHeader.dec(header)))
            : (results[call] ?? "0x"),
        storageDiff: [],
        offchainStorageDiff: [],
        runtimeLogs: [],
      };
    },
  };
};

const forkOf = async (executor = idleExecutor, source = memorySource()) => {
  const chain = createChain(source, executor, pino({ level: "silent" }));
  const hash = await firstValueFrom(chain.finalized$);
  return { chain, hash };
};

const holdSourceReads = (source: Source) => {
  const started = Promise.withResolvers<void>();
  const released = Promise.withResolvers<void>();
  const hold =
    <A extends unknown[], R>(read: (...args: A) => Promise<R>) =>
    async (...args: A) => {
      started.resolve();
      const result = await read(...args);
      await released.promise;
      return result;
    };
  source.getStorage = hold(source.getStorage);
  source.getStorageBatch = hold(source.getStorageBatch);
  source.getStorageDescendants = hold(source.getStorageDescendants);
  return { started: started.promise, release: released.resolve };
};

const forkWithHeldReads = async () => {
  const source = memorySource();
  const { chain, hash } = await forkOf(idleExecutor, source);
  return { chain, hash, ...holdSourceReads(source) };
};

const buildingFork = async () => {
  const { chain, hash } = await forkOf(emptyBlockExecutor());
  let height = 1;
  const childOf = async (parent: HexString) =>
    (
      await chain.newBlock({
        parent,
        unsafeBlockHeight: ++height,
        transactions: [],
        xcm: { dmp: [], hrmp: {} },
        storage: {},
        disableOnIdle: false,
      })
    ).hash;
  return { chain, hash, childOf };
};

describe("chain.getStorage", () => {
  const key = mapKeys[0]!;
  const written = new Uint8Array([9]);
  const reads = {
    single: async (chain: Chain, hash: HexString) =>
      (await chain.getStorage(hash, key)).value,
    batch: async (chain: Chain, hash: HexString) =>
      (await chain.getStorageBatch(hash, [key]))[0]!.value,
  };

  for (const [name, read] of Object.entries(reads)) {
    test(`keeps a delete made while a ${name} source read is pending`, async () => {
      const { chain, hash, started, release } = await forkWithHeldReads();
      const pending = read(chain, hash);
      await started;
      chain.setStorage(hash, { [key]: null });
      release();

      expect(await pending).toBeNull();
      expect(await read(chain, hash)).toBeNull();
    });

    test(`keeps a value set while a ${name} source read is pending`, async () => {
      const { chain, hash, started, release } = await forkWithHeldReads();
      const pending = read(chain, hash);
      await started;
      chain.setStorage(hash, { [key]: written });
      release();

      expect(await pending).toEqual(written);
      expect(await read(chain, hash)).toEqual(written);
    });

    for (const value of [written, null])
      test(`returns the child block's ${value ? "value" : "delete"} written while a ${name} source read is pending`, async () => {
        const source = memorySource();
        const { chain, hash } = await forkOf(emptyBlockExecutor(), source);
        const { hash: child } = await chain.newBlock({
          parent: hash,
          unsafeBlockHeight: 2,
          transactions: [],
          xcm: { dmp: [], hrmp: {} },
          storage: {},
          disableOnIdle: false,
        });
        const { started, release } = holdSourceReads(source);
        const pending = read(chain, child);
        await started;
        chain.setStorage(child, { [key]: value });
        release();

        expect(await pending).toEqual(value);
      });
  }

  test("returns one state for a batch read across a pending write", async () => {
    const source = memorySource();
    const { chain, hash } = await forkOf(idleExecutor, source);
    const [warm, cold] = mapKeys as [HexString, HexString];
    await chain.getStorage(hash, warm);
    const { started, release } = holdSourceReads(source);
    const pending = chain.getStorageBatch(hash, [warm, cold]);
    await started;
    chain.setStorage(hash, { [warm]: written, [cold]: written });
    release();

    expect((await pending).map((node) => node.value)).toEqual([
      written,
      written,
    ]);
  });
});

describe("chain.getStorageDescendants", () => {
  test("returns the changes made while the source load is pending", async () => {
    const { chain, hash, started, release } = await forkWithHeldReads();
    chain.setStorage(hash, { [mapKeys[0]!]: new Uint8Array([9]) });
    const pending = chain.getStorageDescendants(hash, mapPrefix);
    await started;
    chain.setStorage(hash, { [mapKeys[0]!]: null });
    release();

    expect(Object.keys(await pending)).toEqual(mapKeys.slice(1));
  });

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

describe("chain.getStorageDiff", () => {
  const key = mapKeys[0]!;
  const descendant: HexString = `${key}00`;
  const sourceValue = Binary.fromText(key);
  const absentKey: HexString = `${otherPrefix}01`;
  const diffAt = async (
    chain: Chain,
    storageKey: HexString,
    hash: HexString,
    baseHash?: HexString
  ) => (await chain.getStorageDiff(hash, baseHash))[storageKey];

  test("reports deleting a key nobody loaded, with its prev once loaded", async () => {
    const { chain, hash, childOf } = await buildingFork();
    const child = await childOf(await childOf(hash));
    chain.setStorage(child, { [key]: null });

    expect(await diffAt(chain, key, child)).toEqual({
      value: null,
      prev: undefined,
    });

    await chain.getStorage(hash, key);

    expect(await diffAt(chain, key, child)).toEqual({
      value: null,
      prev: sourceValue,
    });
  });

  test("reports deleting a key that has descendants", async () => {
    const { chain, hash, childOf } = await buildingFork();
    const parent = await childOf(hash);
    chain.setStorage(parent, { [descendant]: new Uint8Array([1]) });
    const child = await childOf(parent);
    chain.setStorage(child, { [key]: null });

    expect(await diffAt(chain, key, child)).toEqual({
      value: null,
      prev: undefined,
    });
  });

  test("reports an absent prev for a key deleted in the parent", async () => {
    const { chain, hash, childOf } = await buildingFork();
    await chain.getStorage(hash, key);
    const parent = await childOf(hash);
    chain.setStorage(parent, { [key]: null });
    const child = await childOf(parent);
    chain.setStorage(child, { [key]: new Uint8Array([7]) });

    expect(await diffAt(chain, key, child)).toEqual({
      value: new Uint8Array([7]),
      prev: null,
    });
  });

  test("reports an absent prev for a key the source doesn't have", async () => {
    const { chain, hash, childOf } = await buildingFork();
    await chain.getStorage(hash, absentKey);
    const child = await childOf(hash);
    chain.setStorage(child, { [absentKey]: new Uint8Array([7]) });

    expect(await diffAt(chain, absentKey, child)).toEqual({
      value: new Uint8Array([7]),
      prev: null,
    });
  });

  test("omits a key set again to the same value", async () => {
    const { chain, hash, childOf } = await buildingFork();
    const parent = await childOf(hash);
    chain.setStorage(parent, { [key]: new Uint8Array([2]) });
    const child = await childOf(parent);
    chain.setStorage(child, { [key]: new Uint8Array([2]) });

    expect(await diffAt(chain, key, child)).toBeUndefined();
  });

  test("omits a key the target inherits from the source", async () => {
    const { chain, hash, childOf } = await buildingFork();
    const base = await childOf(hash);
    chain.setStorage(base, { [descendant]: sourceValue, [key]: sourceValue });
    const target = await childOf(hash);
    chain.setStorage(target, { [descendant]: sourceValue });
    await chain.getStorage(hash, key);

    expect(await diffAt(chain, key, target, base)).toBeUndefined();
  });
});
