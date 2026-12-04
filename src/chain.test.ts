import { blockHeader } from "@polkadot-api/substrate-bindings";
import { describe, expect, test } from "bun:test";
import pino from "pino";
import { Binary, type HexString } from "polkadot-api";
import { firstValueFrom } from "rxjs";
import { createChain, type Chain, type ChainOptions } from "./chain";
import type { Executor, RuntimeVersion } from "./executor/interface";
import { KeysPageUnsupportedError, type Source } from "./source";
import { KEYS_PAGE_SIZE } from "./source-keys";

const mapPrefix: HexString = `0x${"aa".repeat(32)}`;
const otherPrefix: HexString = `0x${"bb".repeat(32)}`;
const mapKey = (i: number): HexString =>
  `${mapPrefix}${i.toString(16).padStart(8, "0")}`;
const mapKeys = Array.from({ length: KEYS_PAGE_SIZE + 5 }, (_, i) =>
  mapKey(i * 2)
);
const adjacentPrefix: HexString = `0x${"aa".repeat(31)}ab`;
const hashedKey = (prefix: HexString, i: number): HexString =>
  `${prefix}${new Bun.CryptoHasher("sha256").update(`${i}`).digest("hex").slice(0, 48)}`;
const smallPrefix: HexString = `0x${"cc".repeat(32)}`;
const smallKeys = [1, 2, 3].map((i): HexString => `${smallPrefix}0${i}`);

const memorySource = (
  keysPage: "supported" | "unsupported" | "absent",
  extraKeys: HexString[] = []
) => {
  const storage = new Map<HexString, Uint8Array>([
    ...extraKeys.map((key) => [key, Binary.fromText(key)] as const),
    ["0x3a636f6465", new Uint8Array([0])],
    ...mapKeys.map((key) => [key, Binary.fromText(key)] as const),
    [`${otherPrefix}00`, new Uint8Array([1])],
    ...[smallPrefix, ...smallKeys].map(
      (key) => [key, Binary.fromText(key)] as const
    ),
  ]);
  const sortedKeys = [...storage.keys()].sort();
  const keysUnder = (prefix: HexString) =>
    sortedKeys.filter((key) => key.startsWith(prefix));
  const calls = { keysPage: 0, descendants: 0, valueRequests: 0 };
  const readKeys: HexString[] = [];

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
    getStorage: async (key) => {
      calls.valueRequests++;
      readKeys.push(key);
      return storage.get(key) ?? null;
    },
    getStorageBatch: async (keys) => {
      calls.valueRequests++;
      readKeys.push(...keys);
      return keys.map((key) => storage.get(key) ?? null);
    },
    getStorageDescendants: async (prefix) => {
      calls.descendants++;
      return Object.fromEntries(
        keysUnder(prefix).map((key) => [key, storage.get(key)!])
      );
    },
    getChainSpecData: () => new Promise(() => {}),
    destroy: () => {},
  };
  if (keysPage === "absent") return { source, calls, readKeys };

  source.getKeysPage = async (prefix, startKey, count) => {
    calls.keysPage++;
    if (keysPage === "unsupported")
      throw new KeysPageUnsupportedError(new Error("Method not found"));
    return keysUnder(prefix)
      .filter((key) => key > startKey)
      .slice(0, count);
  };
  return { source, calls, readKeys };
};

const idleExecutor: Executor = {
  getRuntimeVersion: async () => ({}) as RuntimeVersion,
  runRuntimeCall: () => new Promise(() => {}),
  createProof: () => new Promise(() => {}),
  decodeProof: () => new Promise(() => {}),
};

const walk = async (chain: Chain, hash: HexString, prefix: HexString) => {
  const walked: HexString[] = [];
  for (
    let key = await chain.getNextKey(hash, prefix, prefix);
    key;
    key = await chain.getNextKey(hash, prefix, key)
  )
    walked.push(key);
  return walked;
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

const forkOf = async (
  keysPage: "supported" | "unsupported" | "absent",
  executor = idleExecutor
) => {
  const { source, calls, readKeys } = memorySource(keysPage);
  const chain = createChain(source, executor, pino({ level: "silent" }));
  const hash = await firstValueFrom(chain.finalized$);
  calls.valueRequests = 0;
  readKeys.length = 0;
  return { chain, calls, readKeys, hash, source };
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

const forkWithHeldReads = async (
  keysPage: "supported" | "unsupported" | "absent" = "absent"
) => {
  const { chain, hash, source, readKeys } = await forkOf(keysPage);
  return { chain, hash, readKeys, ...holdSourceReads(source) };
};

const letBackgroundWorkRun = () => Bun.sleep(0);

const buildingFork = async (
  keysPage: "supported" | "unsupported" | "absent" = "absent"
) => {
  const { chain, hash } = await forkOf(keysPage, emptyBlockExecutor());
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
        const { chain, hash, source } = await forkOf(
          "absent",
          emptyBlockExecutor()
        );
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
    const { chain, hash, source } = await forkOf("absent");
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

  test("reads a key once while its source read is pending", async () => {
    const { chain, hash, readKeys, started, release } =
      await forkWithHeldReads();
    const other = mapKeys[1]!;
    const pending = Promise.all([
      reads.single(chain, hash),
      reads.batch(chain, hash),
      chain.getStorageBatch(hash, [other, key]),
      reads.single(chain, hash),
    ]);
    await started;
    release();

    const [single, batch, [otherNode, keyNode], again] = await pending;
    expect([single, batch, keyNode!.value, again]).toEqual(
      Array(4).fill(Binary.fromText(key))
    );
    expect(otherNode!.value).toEqual(Binary.fromText(other));
    expect(readKeys.toSorted()).toEqual([key, other]);
  });

  test("keeps a value set while a shared source read is pending", async () => {
    const { chain, hash, started, release } = await forkWithHeldReads();
    const pending = Promise.all([
      reads.single(chain, hash),
      reads.batch(chain, hash),
    ]);
    await started;
    chain.setStorage(hash, { [key]: written });
    release();

    expect(await pending).toEqual([written, written]);
  });
});

describe("chain.getStorage of storage item entries", () => {
  const absentSmallKey: HexString = `${smallPrefix}09`;
  const sourceValue = (key: HexString) => Binary.fromText(key);
  const written = new Uint8Array([9]);

  test("loads a small item whole on the first read into it", async () => {
    const { chain, calls, readKeys, hash } = await forkOf("supported");

    const values = [(await chain.getStorage(hash, smallKeys[0]!)).value];
    await letBackgroundWorkRun();
    for (const key of [absentSmallKey, ...smallKeys.slice(1)])
      values.push((await chain.getStorage(hash, key)).value);

    expect(values).toEqual([
      sourceValue(smallKeys[0]!),
      null,
      ...smallKeys.slice(1).map(sourceValue),
    ]);
    expect(calls.keysPage).toBe(1);
    expect(readKeys).toEqual([
      smallKeys[0]!,
      smallPrefix,
      ...smallKeys.slice(1),
    ]);
  });

  test("knows every key of an empty item after the first read into it", async () => {
    const { chain, calls, readKeys, hash } = await forkOf("supported");
    const emptyPrefix: HexString = `0x${"dd".repeat(32)}`;

    expect((await chain.getStorage(hash, `${emptyPrefix}01`)).value).toBeNull();
    await letBackgroundWorkRun();
    expect((await chain.getStorage(hash, `${emptyPrefix}02`)).value).toBeNull();
    expect(calls).toEqual({ keysPage: 1, descendants: 0, valueRequests: 2 });
    expect(readKeys).toEqual([`${emptyPrefix}01`, emptyPrefix]);
  });

  test("loads small items whole from a batch read", async () => {
    const { chain, calls, readKeys, hash } = await forkOf("supported");

    const nodes = await chain.getStorageBatch(hash, [
      smallKeys[1]!,
      absentSmallKey,
      mapKeys[0]!,
    ]);
    await letBackgroundWorkRun();
    const values = [];
    for (const key of smallKeys)
      values.push((await chain.getStorage(hash, key)).value);

    expect(nodes.map((node) => node.value)).toEqual([
      sourceValue(smallKeys[1]!),
      null,
      sourceValue(mapKeys[0]!),
    ]);
    expect(values).toEqual(smallKeys.map(sourceValue));
    expect(calls.keysPage).toBe(2);
    expect(readKeys.toSorted()).toEqual([
      mapKeys[0]!,
      smallPrefix,
      ...smallKeys,
      absentSmallKey,
    ]);
  });

  test("reads single keys of an item larger than one key page", async () => {
    const { chain, calls, readKeys, hash } = await forkOf("supported");

    for (const key of mapKeys.slice(0, 2))
      expect((await chain.getStorage(hash, key)).value).toEqual(
        sourceValue(key)
      );
    expect(calls).toEqual({ keysPage: 1, descendants: 0, valueRequests: 2 });
    expect(readKeys).toEqual(mapKeys.slice(0, 2));
  });

  test("reads a storage value on its own", async () => {
    const { chain, calls, readKeys, hash } = await forkOf("supported");

    expect((await chain.getStorage(hash, smallPrefix)).value).toEqual(
      sourceValue(smallPrefix)
    );
    expect(calls).toEqual({ keysPage: 0, descendants: 0, valueRequests: 1 });
    expect(readKeys).toEqual([smallPrefix]);
  });

  test.each(["unsupported", "absent"] as const)(
    "reads single keys when the source can't list keys (key listing %s)",
    async (keysPage) => {
      const { chain, calls, readKeys, hash } = await forkOf(keysPage);

      for (const key of smallKeys.slice(0, 2))
        expect((await chain.getStorage(hash, key)).value).toEqual(
          sourceValue(key)
        );
      expect(calls).toEqual({
        keysPage: keysPage === "unsupported" ? 1 : 0,
        descendants: 0,
        valueRequests: 2,
      });
      expect(readKeys).toEqual(smallKeys.slice(0, 2));
    }
  );

  test("keeps block changes when a read loads the item whole", async () => {
    const { chain, hash } = await forkOf("supported");
    chain.setStorage(hash, { [smallKeys[1]!]: null, [smallKeys[2]!]: written });

    await chain.getStorage(hash, smallKeys[0]!);

    expect((await chain.getStorage(hash, smallKeys[1]!)).value).toBeNull();
    expect((await chain.getStorage(hash, smallKeys[2]!)).value).toEqual(
      written
    );
  });

  test("keeps changes made while the item load is pending", async () => {
    const { chain, hash, started, release } =
      await forkWithHeldReads("supported");
    const pending = chain.getStorage(hash, smallKeys[0]!);
    await started;
    chain.setStorage(hash, { [smallKeys[0]!]: null, [smallKeys[1]!]: written });
    release();

    expect((await pending).value).toBeNull();
    expect((await chain.getStorage(hash, smallKeys[1]!)).value).toEqual(
      written
    );
  });

  test("reads the item key once when an item load overlaps its pending read", async () => {
    const { chain, hash, readKeys, started, release } =
      await forkWithHeldReads("supported");
    const itemKey = chain.getStorage(hash, smallPrefix);
    await started;
    const entry = chain.getStorage(hash, smallKeys[0]!);
    await letBackgroundWorkRun();
    release();

    expect((await itemKey).value).toEqual(sourceValue(smallPrefix));
    expect((await entry).value).toEqual(sourceValue(smallKeys[0]!));
    expect(readKeys.toSorted()).toEqual([smallPrefix, ...smallKeys]);
  });

  const forkWith = async (changeSource: (source: Source) => void) => {
    const { source } = memorySource("supported");
    changeSource(source);
    const chain = createChain(source, idleExecutor, pino({ level: "silent" }));
    return { chain, hash: await firstValueFrom(chain.finalized$) };
  };
  const stalled = () => new Promise<never>(() => {});

  test("answers a point read while the item key listing stalls", async () => {
    const { chain, hash } = await forkWith((source) => {
      source.getKeysPage = stalled;
    });

    expect((await chain.getStorage(hash, smallKeys[0]!)).value).toEqual(
      sourceValue(smallKeys[0]!)
    );
  }, 1000);

  test("answers a point read while the item load stalls on another key", async () => {
    const { chain, hash } = await forkWith((source) => {
      const { getStorage } = source;
      source.getStorage = (key) =>
        key === smallKeys[1] ? stalled() : getStorage(key);
    });

    expect((await chain.getStorage(hash, smallKeys[0]!)).value).toEqual(
      sourceValue(smallKeys[0]!)
    );
  }, 1000);

  const failReadsOf = (
    source: Source,
    key: HexString,
    failure: () => Promise<never>
  ) => {
    const { getStorage, getStorageBatch } = source;
    source.getStorage = (read) => (read === key ? failure() : getStorage(read));
    source.getStorageBatch = (reads) =>
      reads.includes(key) ? failure() : getStorageBatch(reads);
  };

  test("answers another key of an item while the item load stalls on one value", async () => {
    const { chain, hash } = await forkWith((source) =>
      failReadsOf(source, smallKeys[1]!, stalled)
    );

    await chain.getStorage(hash, smallKeys[0]!);
    await letBackgroundWorkRun();

    expect((await chain.getStorage(hash, smallKeys[2]!)).value).toEqual(
      sourceValue(smallKeys[2]!)
    );
  }, 1000);

  test("answers another key of an item when the item load fails on one value", async () => {
    const failure = Promise.withResolvers<never>();
    failure.promise.catch(() => {});
    const { chain, hash } = await forkWith((source) =>
      failReadsOf(source, smallKeys[1]!, () => failure.promise)
    );

    await chain.getStorage(hash, smallKeys[0]!);
    await letBackgroundWorkRun();
    const other = chain.getStorage(hash, smallKeys[2]!);
    await letBackgroundWorkRun();
    failure.reject(new Error("source read failed"));

    expect((await other).value).toEqual(sourceValue(smallKeys[2]!));
  }, 1000);

  test("fails a point read as soon as its own source read fails", async () => {
    const { chain, hash } = await forkWith((source) => {
      source.getKeysPage = stalled;
      const { getStorage } = source;
      source.getStorage = async (key) => {
        if (key === smallKeys[0]) throw new Error("source read failed");
        return getStorage(key);
      };
    });

    const failure = await chain.getStorage(hash, smallKeys[0]!).then(
      () => null,
      (error: Error) => error.message
    );
    expect(failure).toBe("source read failed");
  }, 1000);
});

describe("chain.getStorage of sub-map entries", () => {
  const bigItemPrefix: HexString = `0x${"ee".repeat(32)}`;
  const subMap = (id: number): HexString =>
    `${bigItemPrefix}${id.toString(16).padStart(2, "0")}`;
  const subMapKey = (id: number, i: number): HexString =>
    `${subMap(id)}${i.toString(16).padStart(4, "0")}`;
  const subMapKeys = (id: number, count: number) =>
    Array.from({ length: count }, (_, i) => subMapKey(id, i * 2 + 2));
  const SUB_MAP_KEY_LIMIT = 10 * KEYS_PAGE_SIZE;
  const [small, multiPage, huge] = [1, 2, 3];
  const sourceKeys = [
    ...subMapKeys(small, 3),
    ...subMapKeys(multiPage, KEYS_PAGE_SIZE + 5),
    ...subMapKeys(huge, SUB_MAP_KEY_LIMIT + 1),
  ];
  const subMapPrefixOf = (key: HexString) =>
    key.startsWith(bigItemPrefix) && key.length === subMapKey(0, 0).length
      ? (key.slice(0, subMap(0).length) as HexString)
      : null;
  const sourceValue = (key: HexString) => Binary.fromText(key);
  const absentKey = subMapKey(small, 1);
  const [first, second, third] = subMapKeys(small, 3) as [
    HexString,
    HexString,
    HexString,
  ];

  const subMapFork = async (
    keysPage: "supported" | "unsupported" | "absent" = "supported",
    changeSource: (source: Source) => void = () => {},
    options: ChainOptions = { subMapPrefixes: async () => subMapPrefixOf }
  ) => {
    const { source, calls, readKeys } = memorySource(keysPage, sourceKeys);
    changeSource(source);
    const chain = createChain(
      source,
      idleExecutor,
      pino({ level: "silent" }),
      options
    );
    const hash = await firstValueFrom(chain.finalized$);
    await letBackgroundWorkRun();
    Object.assign(calls, { keysPage: 0, descendants: 0, valueRequests: 0 });
    readKeys.length = 0;
    const read = async (key: HexString) => {
      const { value } = await chain.getStorage(hash, key);
      await letBackgroundWorkRun();
      return value;
    };
    return { chain, hash, calls, readKeys, read };
  };

  test("loads a sub-map whole on the second read into it", async () => {
    const { calls, readKeys, read } = await subMapFork();

    const values = [];
    for (const key of [first, second, third, absentKey])
      values.push(await read(key));

    expect(values).toEqual([
      sourceValue(first),
      sourceValue(second),
      sourceValue(third),
      null,
    ]);
    expect(readKeys.toSorted()).toEqual([subMap(small), first, second, third]);
    expect(calls).toEqual({ keysPage: 2, descendants: 0, valueRequests: 3 });
  });

  test("reads a single key on the first read into a sub-map", async () => {
    const { calls, readKeys, read } = await subMapFork();

    await read(first);

    expect(readKeys).toEqual([first]);
    expect(calls).toEqual({ keysPage: 1, descendants: 0, valueRequests: 1 });
  });

  test("loads a sub-map whole from a batch read of two of its keys", async () => {
    const { chain, hash, readKeys, read } = await subMapFork();

    await chain.getStorageBatch(hash, [first, second]);
    await letBackgroundWorkRun();
    readKeys.length = 0;

    expect(await read(third)).toEqual(sourceValue(third));
    expect(readKeys).toEqual([]);
  });

  test("counts a key named twice in a batch as one read into its sub-map", async () => {
    const { chain, hash, calls, readKeys } = await subMapFork();

    await chain.getStorageBatch(hash, [first, first]);
    await letBackgroundWorkRun();

    expect(readKeys).toEqual([first]);
    expect(calls).toEqual({ keysPage: 1, descendants: 0, valueRequests: 1 });
  });

  test("loads a sub-map larger than one key page in bulk", async () => {
    const { calls, readKeys, read } = await subMapFork();
    const keys = subMapKeys(multiPage, KEYS_PAGE_SIZE + 5);

    await read(keys[0]!);
    await read(keys[1]!);
    const sourceReads = { ...calls };
    readKeys.length = 0;
    const values = [];
    for (const key of keys) values.push(await read(key));

    expect(values).toEqual(keys.map(sourceValue));
    expect(readKeys).toEqual([]);
    expect(sourceReads).toEqual({
      keysPage: 3,
      descendants: 0,
      valueRequests: 2 + Math.ceil((KEYS_PAGE_SIZE + 4) / 200),
    });
  });

  test("reads single keys of a sub-map larger than ten key pages", async () => {
    const { readKeys, read } = await subMapFork();
    const keys = subMapKeys(huge, 3);

    for (const key of keys) await read(key);

    expect(readKeys).toEqual(keys);
  });

  const holdBulkReads = (source: Source) => {
    const started = Promise.withResolvers<void>();
    const outcome = Promise.withResolvers<void>();
    const { getStorageBatch } = source;
    source.getStorageBatch = async (keys) => {
      started.resolve();
      await outcome.promise;
      return getStorageBatch(keys);
    };
    return {
      started: started.promise,
      release: () => outcome.resolve(),
      fail: () => outcome.reject(new Error("bulk read failed")),
    };
  };

  const subMapForkWithHeldBulkReads = async (
    changeSource: (source: Source) => void = () => {}
  ) => {
    let bulk!: ReturnType<typeof holdBulkReads>;
    const fork = await subMapFork("supported", (source) => {
      bulk = holdBulkReads(source);
      changeSource(source);
    });
    await fork.read(first);
    await fork.read(second);
    await bulk.started;
    return { ...fork, bulk };
  };

  test("keeps a value written while the sub-map load is pending", async () => {
    const { chain, hash, read, bulk } = await subMapForkWithHeldBulkReads();
    const written = new Uint8Array([9]);
    chain.setStorage(hash, { [third]: written });
    bulk.release();
    await letBackgroundWorkRun();

    expect(await read(third)).toEqual(written);
  });

  test("answers a read that waits on a failed sub-map load", async () => {
    const { chain, hash, bulk } = await subMapForkWithHeldBulkReads();
    const pending = chain.getStorage(hash, third);
    await letBackgroundWorkRun();
    bulk.fail();

    expect((await pending).value).toEqual(sourceValue(third));
  }, 1000);

  test("answers a read whose own request outlives a failed sub-map load", async () => {
    const ownRead = Promise.withResolvers<void>();
    let readsOfThird = 0;
    const { chain, hash, bulk } = await subMapForkWithHeldBulkReads(
      (source) => {
        const { getStorage } = source;
        source.getStorage = async (key) => {
          if (key !== third) return getStorage(key);
          readsOfThird++;
          if (readsOfThird > 1) throw new Error("fallback read failed");
          await ownRead.promise;
          return getStorage(key);
        };
      }
    );
    const pending = chain.getStorage(hash, third);
    await letBackgroundWorkRun();
    bulk.fail();
    await letBackgroundWorkRun();
    ownRead.resolve();

    expect((await pending).value).toEqual(sourceValue(third));
    expect(readsOfThird).toBe(2);
  }, 1000);

  test("answers a read into a sub-map while its bulk read stalls", async () => {
    const { readKeys, read, bulk } = await subMapForkWithHeldBulkReads();
    readKeys.length = 0;

    expect(await Promise.all([read(third), read(third)])).toEqual([
      sourceValue(third),
      sourceValue(third),
    ]);
    expect(readKeys).toEqual([third]);

    bulk.release();
    await letBackgroundWorkRun();
    readKeys.length = 0;
    expect(await read(absentKey)).toBeNull();
    expect(readKeys).toEqual([]);
  }, 1000);

  test("loads a sub-map with single reads when its bulk read throws", async () => {
    const { read, readKeys } = await subMapFork("supported", (source) => {
      source.getStorageBatch = () => {
        throw new Error("bulk reads unsupported");
      };
    });
    await read(first);
    await read(second);
    readKeys.length = 0;

    expect(await read(third)).toEqual(sourceValue(third));
    expect(await read(absentKey)).toBeNull();
    expect(readKeys).toEqual([]);
  });

  test("keeps at most 64 single reads in flight when the bulk reads of a sub-map fail", async () => {
    const keys = subMapKeys(multiPage, KEYS_PAGE_SIZE + 5);
    const reads = { inFlight: 0, maxInFlight: 0, done: 0 };
    const { read, readKeys } = await subMapFork("supported", (source) => {
      const { getStorage } = source;
      source.getStorageBatch = async () => {
        throw new Error("bulk read failed");
      };
      source.getStorage = async (key) => {
        if (key === keys[0] || key === keys[1]) return getStorage(key);
        reads.maxInFlight = Math.max(reads.maxInFlight, ++reads.inFlight);
        await Bun.sleep(1);
        reads.inFlight--;
        reads.done++;
        return getStorage(key);
      };
    });

    await read(keys[0]!);
    await read(keys[1]!);
    while (reads.done < keys.length - 1) await Bun.sleep(1);
    readKeys.length = 0;
    const values = [];
    for (const key of keys) values.push(await read(key));

    expect(values).toEqual(keys.map(sourceValue));
    expect(readKeys).toEqual([]);
    expect(reads.maxInFlight).toBe(64);
  });

  test("answers a read into a sub-map while its key listing stalls", async () => {
    const { read } = await subMapFork("supported", (source) => {
      const { getKeysPage } = source;
      source.getKeysPage = (prefix, startKey, count) =>
        prefix === subMap(small)
          ? new Promise(() => {})
          : getKeysPage!(prefix, startKey, count);
    });

    await read(first);
    expect(await read(second)).toEqual(sourceValue(second));
    expect(await read(third)).toEqual(sourceValue(third));
  }, 1000);

  test.each(["unsupported", "absent"] as const)(
    "reads single keys of sub-maps when the source can't list keys (key listing %s)",
    async (keysPage) => {
      const { calls, readKeys, read } = await subMapFork(keysPage);

      for (const key of [first, second, third]) await read(key);

      expect(readKeys).toEqual([first, second, third]);
      expect(calls.descendants).toBe(0);
    }
  );

  test("reads single keys of sub-maps without a storage layout", async () => {
    const { readKeys, read } = await subMapFork("supported", () => {}, {});

    for (const key of [first, second, third]) await read(key);

    expect(readKeys).toEqual([first, second, third]);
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
    const { chain, hash } = await forkOf("absent");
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

  test("lists a prefix that fits one key page without the descendants request", async () => {
    const { chain, calls, readKeys, hash } = await forkOf("supported");

    const descendants = await chain.getStorageDescendants(hash, smallPrefix);

    expect(Object.keys(descendants)).toEqual([smallPrefix, ...smallKeys]);
    expect(calls.keysPage).toBe(1);
    expect(calls.descendants).toBe(0);
    expect(readKeys.toSorted()).toEqual([smallPrefix, ...smallKeys]);
  });

  test("lists a prefix larger than one key page with the descendants request", async () => {
    const { chain, calls, hash } = await forkOf("supported");

    const descendants = await chain.getStorageDescendants(hash, mapPrefix);

    expect(Object.keys(descendants)).toEqual(mapKeys);
    expect(calls).toEqual({ keysPage: 1, descendants: 1, valueRequests: 0 });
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

describe("chain.getNextKey", () => {
  for (const keysPage of ["supported", "absent"] as const)
    test(`returns a live key when keys are deleted while the source lists them (${keysPage})`, async () => {
      const { source } = memorySource(keysPage);
      const started = Promise.withResolvers<void>();
      const released = Promise.withResolvers<void>();
      const hold =
        <A extends unknown[], R>(list: (...args: A) => Promise<R>) =>
        async (...args: A) => {
          started.resolve();
          await released.promise;
          return list(...args);
        };
      source.getStorageDescendants = hold(source.getStorageDescendants);
      if (source.getKeysPage) source.getKeysPage = hold(source.getKeysPage);
      const chain = createChain(
        source,
        idleExecutor,
        pino({ level: "silent" })
      );
      const hash = await firstValueFrom(chain.finalized$);
      const [deletedSourceKey, liveSourceKey] = mapKeys as [
        HexString,
        HexString,
      ];
      const deletedBlockKey = mapKey(1);
      chain.setStorage(hash, { [deletedBlockKey]: new Uint8Array([1]) });

      const pending = chain.getNextKey(hash, mapPrefix, mapPrefix);
      await started.promise;
      chain.setStorage(hash, {
        [deletedSourceKey]: null,
        [deletedBlockKey]: null,
      });
      released.resolve();

      expect(await pending).toBe(liveSourceKey);
    });

  test("walks the source keys across pages", async () => {
    const { chain, calls, hash } = await forkOf("supported");

    expect(await walk(chain, hash, mapPrefix)).toEqual(mapKeys);
    expect(calls).toEqual({ keysPage: 2, descendants: 0, valueRequests: 0 });
  });

  test("includes keys set on the block and skips keys deleted on it", async () => {
    const { chain, hash } = await forkOf("supported");
    await chain.getStorage(hash, mapKeys[3]!);

    chain.setStorage(hash, {
      [mapKey(1)]: new Uint8Array([1]),
      [mapKeys[2]!]: null,
      [mapKeys[3]!]: null,
      [mapKey(KEYS_PAGE_SIZE * 4)]: new Uint8Array([1]),
    });

    expect(await walk(chain, hash, mapPrefix)).toEqual([
      mapKeys[0]!,
      mapKey(1),
      mapKeys[1]!,
      ...mapKeys.slice(4),
      mapKey(KEYS_PAGE_SIZE * 4),
    ]);
  });

  test("stops paging through deleted keys past a key set on the block", async () => {
    const { chain, calls, hash } = await forkOf("supported");
    const blockKey: HexString = `${mapPrefix}00`;
    chain.setStorage(hash, {
      [blockKey]: new Uint8Array([1]),
      ...Object.fromEntries(mapKeys.map((key) => [key, null])),
    });

    expect(await chain.getNextKey(hash, mapPrefix, mapPrefix)).toBe(blockKey);
    expect(calls).toEqual({ keysPage: 1, descendants: 0, valueRequests: 0 });
  });

  test("walks in a time independent of absent reads under the next storage item", async () => {
    const timedWalk = async (absentReads: number) => {
      const { chain, hash } = await forkOf("supported");
      await chain.getStorageBatch(
        hash,
        Array.from({ length: absentReads }, (_, i) =>
          hashedKey(adjacentPrefix, i)
        )
      );
      const start = performance.now();
      expect(await walk(chain, hash, mapPrefix)).toEqual(mapKeys);
      return performance.now() - start;
    };

    const fastestWalk = async (absentReads: number) => {
      const durations: number[] = [];
      for (let run = 0; run < 5; run++)
        durations.push(await timedWalk(absentReads));
      return Math.min(...durations);
    };

    const withFewAbsentReads = await fastestWalk(30);
    expect(await fastestWalk(300)).toBeLessThan(withFewAbsentReads * 3);
  }, 60_000);

  test("walks the keys of each block", async () => {
    const { chain, hash, childOf } = await buildingFork("supported");
    const child = await childOf(hash);
    const replacement = mapKey(1);
    chain.setStorage(child, {
      [mapKeys[0]!]: null,
      [replacement]: new Uint8Array([1]),
    });

    expect(await walk(chain, child, mapPrefix)).toEqual([
      replacement,
      ...mapKeys.slice(1),
    ]);
    expect(await walk(chain, hash, mapPrefix)).toEqual(mapKeys);
  });

  test.each(["supported", "absent"] as const)(
    "stops at the end of the prefix when the next one is loaded (key listing %s)",
    async (keysPage) => {
      const { chain, hash } = await forkOf(keysPage);
      chain.setStorage(hash, { [`${adjacentPrefix}00`]: new Uint8Array([1]) });
      await chain.getStorage(hash, `${adjacentPrefix}01`);
      await chain.getStorage(hash, mapKeys[0]!);

      expect(await walk(chain, hash, mapPrefix)).toEqual(mapKeys);
      expect(await chain.getNextKey(hash, mapPrefix, mapKeys.at(-1)!)).toBe(
        null
      );
    }
  );

  test("reads each value of a prefix that fits one key page once", async () => {
    const { chain, calls, readKeys, hash } = await forkOf("supported");

    expect(await walk(chain, hash, smallPrefix)).toEqual(smallKeys);
    for (const key of smallKeys)
      expect((await chain.getStorage(hash, key)).value).toEqual(
        Binary.fromText(key)
      );
    expect(await chain.getNextKey(hash, smallPrefix, "0x")).toBe(smallPrefix);
    expect(calls.keysPage).toBe(1);
    expect(calls.descendants).toBe(0);
    expect(readKeys.toSorted()).toEqual([smallPrefix, ...smallKeys]);
  });

  test("keeps block changes when it reads a whole prefix", async () => {
    const { chain, hash } = await forkOf("supported");
    chain.setStorage(hash, {
      [smallKeys[0]!]: null,
      [smallKeys[1]!]: new Uint8Array([9]),
    });

    expect(await walk(chain, hash, smallPrefix)).toEqual(smallKeys.slice(1));
    expect((await chain.getStorage(hash, smallKeys[0]!)).value).toBeNull();
    expect((await chain.getStorage(hash, smallKeys[1]!)).value).toEqual(
      new Uint8Array([9])
    );
  });

  test.each(["supported", "unsupported", "absent"] as const)(
    "starts at the prefix when the cursor sorts before it (key listing %s)",
    async (keysPage) => {
      const { chain, hash } = await forkOf(keysPage);

      expect(await chain.getNextKey(hash, mapPrefix, "0x")).toBe(mapKeys[0]!);

      chain.setStorage(hash, { [mapPrefix]: new Uint8Array([1]) });

      expect(await chain.getNextKey(hash, mapPrefix, "0x")).toBe(mapPrefix);
    }
  );

  test("loads whole prefixes when the source can't list keys", async () => {
    const { chain, calls, hash } = await forkOf("unsupported");
    chain.setStorage(hash, { [mapKeys[0]!]: null });

    expect(await walk(chain, hash, mapPrefix)).toEqual(mapKeys.slice(1));
    expect(await walk(chain, hash, otherPrefix)).toEqual([`${otherPrefix}00`]);
    expect(calls).toEqual({ keysPage: 1, descendants: 2, valueRequests: 0 });
  });

  test("loads whole prefixes when the source has no key listing", async () => {
    const { chain, calls, hash } = await forkOf("absent");

    expect(await walk(chain, hash, mapPrefix)).toEqual(mapKeys);
    expect(calls).toEqual({ keysPage: 0, descendants: 1, valueRequests: 0 });
  });
});
