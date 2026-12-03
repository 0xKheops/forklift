import { describe, expect, test } from "bun:test";
import {
  AccountId,
  Blake2256,
  blockHeader,
  Bytes,
  compact,
  Hex,
  str,
  Struct,
  Tuple,
  u32,
  u8,
  Vector,
} from "@polkadot-api/substrate-bindings";
import {
  BlockHashNotFoundError,
  type JsonRpcMessage,
  type StorageItemResponse,
} from "@polkadot-api/substrate-client";
import pino from "pino";
import { Binary, Enum, type BlockHeader, type HexString } from "polkadot-api";
import { mergeUint8 } from "polkadot-api/utils";
import { BehaviorSubject, filter, firstValueFrom, NEVER, Subject } from "rxjs";
import type { Block } from "../../block-builder/create-block";
import { createChain, type Chain } from "../../chain";
import { getCallCodec, setBlockMeta } from "../../codecs";
import type { Executor, RuntimeVersion } from "../../executor/interface";
import { createServer } from "../../serve";
import type { Source } from "../../source";
import { createTxPool, type TxPool, type TxValidity } from "../../txPool";

const FORK_HEIGHT = 100;
const NUMBER_KEY: HexString = "0x01";
const OTHER_KEY: HexString = "0x02";
const LETTER_KEY: HexString = "0xab";
const runtime: RuntimeVersion = {
  specName: Binary.toHex(Binary.fromText("node-subtensor")),
  implName: Binary.toHex(Binary.fromText("node-subtensor")),
  authoringVersion: 1,
  specVersion: 498,
  implVersion: 1,
  apis: [["0xdf6acb689907609b", 5]],
  transactionVersion: 2,
  stateVersion: 1,
};

const makeHeader = (
  number: number,
  parentHash: HexString,
  seed = String(number)
): BlockHeader => ({
  parentHash,
  number,
  stateRoot: Binary.toHex(Blake2256(Binary.fromText(`state ${seed}`))),
  extrinsicRoot: Binary.toHex(Blake2256(Binary.fromText(`ext ${seed}`))),
  digests: [
    Enum("preRuntime", { engine: "aura", payload: "0x0102030405060708" }),
    Enum("seal", { engine: "aura", payload: "0x0909" }),
  ],
});
const hashOf = (header: BlockHeader) =>
  Binary.toHex(Blake2256(blockHeader.enc(header)));
const u32Hex = (n: number) =>
  Binary.toHex(new Uint8Array(new Uint32Array([n]).buffer));

const createRemote = () => {
  const headers: BlockHeader[] = [];
  let parent: HexString = `0x${"00".repeat(32)}`;
  for (let n = 0; n < FORK_HEIGHT; n++) {
    headers.push(makeHeader(n, parent));
    parent = hashOf(headers[n]!);
  }
  const byHash = new Map(headers.map((h) => [hashOf(h), h]));
  const header = (hash: HexString) => {
    const found = byHash.get(hash);
    if (!found) throw new BlockHashNotFoundError(hash);
    return found;
  };
  const runtimeCalls: Record<string, () => HexString> = {};
  const archive: NonNullable<Source["archive"]> = {
    getHashByHeight: async (n) => (headers[n] ? [hashOf(headers[n]!)] : []),
    getHeader: async (hash) => header(hash),
    getBody: async (hash) => [
      Binary.fromText(`remote body ${header(hash).number}`),
    ],
    call: async (hash, fnName) => {
      const { number } = header(hash);
      if (fnName === "Metadata_metadata")
        return Binary.toHex(Bytes().enc(Binary.fromText(`meta${number}`)));
      const call = runtimeCalls[fnName];
      if (call) return call();
      throw new Error(`${fnName} not mocked`);
    },
    storageSubscription: ((
      hash,
      items,
      _childTrie,
      onItem,
      _onError,
      onDone
    ) => {
      const { number } = header(hash);
      for (const item of items as Array<{ key: HexString }>)
        if (item.key === NUMBER_KEY)
          onItem({
            key: item.key,
            value: u32Hex(number),
          } as StorageItemResponse);
      onDone();
      return () => {};
    }) as NonNullable<Source["archive"]>["storageSubscription"],
  };
  return { genesis: hashOf(headers[0]!), tip: parent, archive, runtimeCalls };
};

const assetHubMetadata = new URL(
  "../../../.papi/metadata/parachain.scale",
  import.meta.url
);

const createWorld = ({ withTxPool = false } = {}) => {
  const remote = createRemote();
  const storage = new Map<HexString, Record<HexString, HexString>>();
  const blocks$ = new BehaviorSubject<Record<HexString, Block>>({});
  const newBlocks$ = new Subject<HexString>();
  const best = new BehaviorSubject<HexString | null>(null);
  const finalized = new BehaviorSubject<HexString | null>(null);

  const insert = (
    header: BlockHeader,
    parent: HexString,
    body: Uint8Array[],
    values: Record<HexString, HexString>
  ) => {
    const block = {
      hash: hashOf(header),
      parent,
      header,
      body,
      runtime,
      code: Binary.fromText("wasm"),
      children: [],
    } as unknown as Block;
    blocks$.getValue()[parent]?.children.push(block.hash);
    storage.set(block.hash, values);
    blocks$.next({ ...blocks$.getValue(), [block.hash]: block });
    return block;
  };

  const forkBase = insert(
    makeHeader(FORK_HEIGHT, remote.tip),
    `0x${"00".repeat(32)}`,
    [Binary.fromText("fork base body")],
    {
      [NUMBER_KEY]: u32Hex(FORK_HEIGHT),
      [OTHER_KEY]: "0xaa",
      [LETTER_KEY]: "0xcc",
    }
  );
  best.next(forkBase.hash);
  finalized.next(forkBase.hash);

  const chain = {
    blocks$,
    newBlocks$,
    best$: best.pipe(filter((v) => v != null)),
    finalized$: finalized.pipe(filter((v) => v != null)),
    logger: pino({ level: "silent" }),
    getBlock: (hash: HexString) => blocks$.getValue()[hash],
    getStorageBatch: async (hash: HexString, keys: HexString[]) =>
      keys.map((key) => {
        const value = storage.get(hash)?.[key];
        return { value: value ? Binary.fromHex(value) : undefined };
      }),
    executor: {
      runRuntimeCall: async ({
        call,
        params,
      }: {
        call: string;
        params: HexString;
      }) => ({
        result: runtimeCalls[call]
          ? await runtimeCalls[call](params)
          : call === "Metadata_metadata"
          ? Binary.toHex(Bytes().enc(Binary.fromText("metadata")))
          : Binary.toHex(Binary.fromText(call)),
      }),
    },
  } as unknown as Chain;
  const runtimeCalls: Record<
    string,
    (params: HexString) => HexString | Promise<HexString>
  > = {};

  const submitted: Uint8Array[] = [];
  const fakeTxPool = {
    validateTx: async (_block: Block, tx: Uint8Array): Promise<TxValidity> =>
      tx[0] === 0xff
        ? { success: false, value: Enum("Invalid", Enum("BadProof")) }
        : tx[0] === 0xfe
        ? { success: false, value: Enum("Unknown", Enum("CannotLookup")) }
        : {
            success: true,
            value: { priority: 0n, longevity: 1n, provides: [], requires: [] },
          },
    addTx: async (tx: Uint8Array) => {
      submitted.push(tx);
    },
    txEvicted$: NEVER,
  } as unknown as TxPool;
  if (withTxPool) {
    runtimeCalls.Metadata_metadata_at_version = async () =>
      Binary.toHex(await Bun.file(assetHubMetadata).bytes());
    setBlockMeta(chain, forkBase);
  }
  const txPool = withTxPool ? createTxPool(chain) : fakeTxPool;

  const source = {
    getChainSpecData: async () => ({
      name: "Bittensor",
      genesisHash: remote.genesis,
      properties: { tokenSymbol: "TAO", tokenDecimals: 9, ss58Format: 42 },
    }),
    archive: remote.archive,
  } as unknown as Source;

  const provider = createServer(
    {
      source,
      chain,
      txPool,
      newBlock: async () => forkBase.hash,
      getOptions: () => ({} as never),
      changeOptions: () => {},
      xcm: { pushDmp: () => {}, pushUmp: () => {}, pushHrmp: () => {} },
    },
    {}
  );

  let blocksAdded = 0;
  const addBlock = (
    parent: HexString,
    options: { body?: Uint8Array[]; values?: Record<HexString, HexString> } = {}
  ) => {
    const number = blocks$.getValue()[parent]!.header.number + 1;
    const block = insert(
      makeHeader(number, parent, `added ${++blocksAdded}`),
      parent,
      options.body ?? [],
      {
        ...storage.get(parent),
        [NUMBER_KEY]: u32Hex(number),
        ...options.values,
      }
    );
    if (withTxPool) setBlockMeta(chain, block);
    newBlocks$.next(block.hash);
    return block.hash;
  };

  return {
    remote,
    forkBase,
    submitted,
    provider,
    source,
    chain,
    runtimeCalls,
    txPool,
    newBlocks$,
    addBlock,
    setBest: (hash: HexString) => best.next(hash),
    finalize: (hash: HexString) => finalized.next(hash),
  };
};

type World = ReturnType<typeof createWorld>;

const validTx = (provides: Uint8Array[], requires: Uint8Array[] = []) => ({
  success: true,
  value: { priority: 1n, longevity: 64n, provides, requires, propagate: true },
});
const staleTx = { success: false, value: Enum("Invalid", Enum("Stale")) };

const answerValidations = async (
  world: World,
  validity: (tx: HexString, at: HexString) => unknown
) => {
  const codec = (await getCallCodec(
    world.forkBase,
    "TaggedTransactionQueue",
    "validate_transaction"
  ))!;
  world.runtimeCalls.TaggedTransactionQueue_validate_transaction = (params) => {
    const [, tx, at] = codec.args.dec(params);
    return Binary.toHex(
      codec.value.enc(validity(Binary.toHex(Binary.toOpaque(tx)), at))
    );
  };
};

const settle = async (condition: () => boolean) => {
  for (let i = 0; i < 100 && !condition(); i++) await Bun.sleep(1);
};

const connect = (provider: ReturnType<typeof createWorld>["provider"]) => {
  const messages: JsonRpcMessage[] = [];
  const connection = provider((msg) => messages.push(msg));
  let nextId = 0;

  const response = async (method: string, params: unknown[] = []) => {
    const id = ++nextId;
    connection.send({ jsonrpc: "2.0", id, method, params });
    await settle(() => messages.some((m) => "id" in m && m.id === id));
    return messages.find((m) => "id" in m && m.id === id) as
      | { result: any; error?: undefined }
      | {
          result?: undefined;
          error: { code: number; message: string; data?: string };
        };
  };
  const request = async (method: string, params: unknown[] = []) => {
    const msg = await response(method, params);
    if (msg.error) throw new Error(`${method}: ${msg.error.message}`);
    return msg.result;
  };
  const notifications = (subscription: string) =>
    messages
      .filter((m: any) => m.params?.subscription === subscription)
      .map((m: any) => ({
        method: m.method as string,
        result: m.params.result,
      }));

  return {
    response,
    request,
    notifications,
    disconnect: () => connection.disconnect(),
  };
};

const reencodedHash = (json: any) =>
  Binary.toHex(
    Blake2256(
      mergeUint8([
        Binary.fromHex(json.parentHash),
        compact.enc(parseInt(json.number, 16)),
        Binary.fromHex(json.stateRoot),
        Binary.fromHex(json.extrinsicsRoot),
        compact.enc(json.digest.logs.length),
        ...json.digest.logs.map(Binary.fromHex),
      ])
    )
  );

describe("legacy chain_* methods", () => {
  test("chain_getBlockHash resolves best, forked, pre-fork and future heights", async () => {
    const world = createWorld();
    const child = world.addBlock(world.forkBase.hash);
    world.setBest(child);
    const rpc = connect(world.provider);

    expect(await rpc.request("chain_getBlockHash")).toBe(child);
    expect(await rpc.request("chain_getBlockHash", [FORK_HEIGHT])).toBe(
      world.forkBase.hash
    );
    expect(await rpc.request("chain_getBlockHash", [0])).toBe(
      world.remote.genesis
    );
    expect(
      await rpc.request("chain_getBlockHash", [FORK_HEIGHT + 5])
    ).toBeNull();
  });

  test("chain_getBlockHash accepts hex heights and lists of heights", async () => {
    const world = createWorld();
    const child = world.addBlock(world.forkBase.hash);
    world.setBest(child);
    const rpc = connect(world.provider);

    expect(await rpc.request("chain_getBlockHash", ["0x64"])).toBe(
      world.forkBase.hash
    );
    expect(
      await rpc.request("chain_getBlockHash", [
        [FORK_HEIGHT - 1, "0x65", FORK_HEIGHT + 5],
      ])
    ).toEqual([world.remote.tip, child, null]);
  });

  test("chain_getBlockHash reads unprefixed strings as hex, like a node", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(
      await rpc.request("chain_getBlockHash", [["10", "a", "64"]])
    ).toEqual([
      await rpc.request("chain_getBlockHash", [16]),
      await rpc.request("chain_getBlockHash", [10]),
      world.forkBase.hash,
    ]);
  });

  test("chain_getBlockHash rejects heights that are not block numbers", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    for (const height of [
      true,
      -1,
      1.5,
      "0x",
      "xyz",
      "0xfffffffffffffffff",
      {},
      [1, false],
      [null],
    ])
      expect(
        (await rpc.response("chain_getBlockHash", [height])).error?.code
      ).toBe(-32602);
  });

  test("chain_getBlockHash checks every height of a list before reading any", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const reads: number[] = [];
    world.remote.archive.getHashByHeight = async (height) => {
      reads.push(height);
      throw new Error("remote node unavailable");
    };

    expect(
      (await rpc.response("chain_getBlockHash", [[99, false]])).error?.code
    ).toBe(-32602);
    expect(reads).toEqual([]);
  });

  test("chain_getHeader returns a JSON header that re-encodes to the block hash", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    const header = await rpc.request("chain_getHeader");
    expect(Object.keys(header).sort()).toEqual([
      "digest",
      "extrinsicsRoot",
      "number",
      "parentHash",
      "stateRoot",
    ]);
    expect(header.number).toBe("0x64");
    expect(header.digest.logs).toHaveLength(2);
    expect(reencodedHash(header)).toBe(world.forkBase.hash);

    const preFork = await rpc.request("chain_getHeader", [world.remote.tip]);
    expect(reencodedHash(preFork)).toBe(world.remote.tip);
  });

  test("chain_getBlock returns header and extrinsics for forked and pre-fork blocks", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(await rpc.request("chain_getBlock", [world.forkBase.hash])).toEqual({
      block: {
        header: await rpc.request("chain_getHeader", [world.forkBase.hash]),
        extrinsics: [Binary.toHex(Binary.fromText("fork base body"))],
      },
      justifications: null,
    });
    const preFork = await rpc.request("chain_getBlock", [world.remote.tip]);
    expect(preFork.block.extrinsics).toEqual([
      Binary.toHex(Binary.fromText(`remote body ${FORK_HEIGHT - 1}`)),
    ]);
  });

  test("chain_getHeader and chain_getBlock return null for a block neither the fork nor the remote node knows", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const unknown = `0x${"ab".repeat(32)}`;

    expect(await rpc.request("chain_getHeader", [unknown])).toBeNull();
    expect(await rpc.request("chain_getBlock", [unknown])).toBeNull();

    world.source.archive = undefined;
    expect(await rpc.request("chain_getHeader", [unknown])).toBeNull();
    expect(await rpc.request("chain_getBlock", [unknown])).toBeNull();
  });

  test("chain_getHeader and chain_getBlock still report remote failures", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    world.source.archive!.getHeader = async () => {
      throw new Error("upstream socket reset");
    };

    for (const method of ["chain_getHeader", "chain_getBlock"])
      expect((await rpc.response(method, [world.remote.tip])).error).toEqual({
        code: -32603,
        message: "upstream socket reset",
      });
  });

  test("chain_getFinalizedHead returns the finalized block", async () => {
    const world = createWorld();
    const child = world.addBlock(world.forkBase.hash);
    world.setBest(child);
    const rpc = connect(world.provider);

    expect(await rpc.request("chain_getFinalizedHead")).toBe(
      world.forkBase.hash
    );
  });
});

describe("legacy state_* methods", () => {
  test("state_getStorage reads forked and pre-fork state", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(await rpc.request("state_getStorage", [NUMBER_KEY])).toBe(
      u32Hex(FORK_HEIGHT)
    );
    expect(await rpc.request("state_getStorage", ["0x03"])).toBeNull();
    expect(
      await rpc.request("state_getStorage", [NUMBER_KEY, world.remote.tip])
    ).toBe(u32Hex(FORK_HEIGHT - 1));
  });

  test("state_queryStorageAt returns one change set with nulls for missing keys", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(
      await rpc.request("state_queryStorageAt", [[NUMBER_KEY, "0x03"]])
    ).toEqual([
      {
        block: world.forkBase.hash,
        changes: [
          [NUMBER_KEY, u32Hex(FORK_HEIGHT)],
          ["0x03", null],
        ],
      },
    ]);
    expect(
      await rpc.request("state_queryStorageAt", [
        [NUMBER_KEY],
        world.remote.tip,
      ])
    ).toEqual([
      {
        block: world.remote.tip,
        changes: [[NUMBER_KEY, u32Hex(FORK_HEIGHT - 1)]],
      },
    ]);
  });

  test("state_* methods report an unknown block as an error", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const unknown = `0x${"ab".repeat(32)}`;

    expect(
      (await rpc.response("state_getStorage", [NUMBER_KEY, unknown])).error
    ).toBeDefined();
    world.source.archive = undefined;
    expect(
      (await rpc.response("state_getStorage", [NUMBER_KEY, unknown])).error
    ).toBeDefined();
  });

  test("storage keys are read as a node reads them: any case, odd lengths padded", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(await rpc.request("state_getStorage", ["0xAB"])).toBe("0xcc");
    expect(await rpc.request("state_getStorage", ["0x1"])).toBe(
      u32Hex(FORK_HEIGHT)
    );
    expect(
      await rpc.request("state_getStorage", ["0x1", world.remote.tip])
    ).toBe(u32Hex(FORK_HEIGHT - 1));
    expect(
      await rpc.request("state_queryStorageAt", [["0x1", "0xAB"]])
    ).toEqual([
      {
        block: world.forkBase.hash,
        changes: [
          [NUMBER_KEY, u32Hex(FORK_HEIGHT)],
          [LETTER_KEY, "0xcc"],
        ],
      },
    ]);
    const sub = await rpc.request("state_subscribeStorage", [["0xAB"]]);
    await settle(() => rpc.notifications(sub).length === 1);
    expect(rpc.notifications(sub)[0]?.result.changes).toEqual([
      [LETTER_KEY, "0xcc"],
    ]);
  });

  test("state_queryStorageAt reads each key once and answers no keys with no change sets", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(
      await rpc.request("state_queryStorageAt", [
        [NUMBER_KEY, "0x03", "0x1", NUMBER_KEY],
      ])
    ).toEqual([
      {
        block: world.forkBase.hash,
        changes: [
          [NUMBER_KEY, u32Hex(FORK_HEIGHT)],
          ["0x03", null],
        ],
      },
    ]);
    expect(await rpc.request("state_queryStorageAt", [[]])).toEqual([]);
  });

  test("storage keys that are not hex are rejected", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    for (const [method, params] of [
      ["state_getStorage", ["0xzz"]],
      ["state_queryStorageAt", [["0x01", "0xzz"]]],
      ["state_subscribeStorage", [["0xzz"]]],
    ] as const)
      expect((await rpc.response(method, [...params])).error?.code).toBe(
        -32602
      );
  });

  test("state_* methods report runtime and remote failures as client errors", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(
      (
        await rpc.response("state_call", [
          "Unknown_api",
          "0x",
          world.remote.tip,
        ])
      ).error
    ).toEqual({ code: 4003, message: "Unknown_api not mocked" });
    world.chain.getStorageBatch = async () => {
      throw new Error("upstream socket reset");
    };
    for (const [method, params] of [
      ["state_getStorage", [NUMBER_KEY]],
      ["state_queryStorageAt", [[NUMBER_KEY]]],
    ] as const)
      expect((await rpc.response(method, [...params])).error).toEqual({
        code: 4003,
        message: "upstream socket reset",
      });
  });

  test("state_call runs the runtime call at the block", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(await rpc.request("state_call", ["Core_version", "0x"])).toBe(
      Binary.toHex(Binary.fromText("Core_version"))
    );
  });

  test("state_getRuntimeVersion returns text names and systemVersion", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(await rpc.request("state_getRuntimeVersion")).toEqual({
      ...runtime,
      specName: "node-subtensor",
      implName: "node-subtensor",
      systemVersion: 1,
    });
  });

  test("state_getRuntimeVersion decodes a remote Core_version by its Core API version", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const coreVersion = (core: number) =>
      [
        str.enc("node-subtensor"),
        str.enc("0x-subtensor"),
        u32.enc(1),
        u32.enc(498),
        u32.enc(1),
        Vector(Tuple(Hex(8), u32)).enc([["0xdf6acb689907609b", core]]),
      ].map(Binary.toHex);
    const remoteRuntime = async (encoded: HexString) => {
      world.remote.runtimeCalls.Core_version = () => encoded;
      return rpc.request("state_getRuntimeVersion", [world.remote.tip]);
    };
    const common = {
      specName: "node-subtensor",
      implName: "0x-subtensor",
      authoringVersion: 1,
      specVersion: 498,
      implVersion: 1,
    };

    expect(
      await remoteRuntime(
        Binary.toHex(
          mergeUint8([
            ...coreVersion(5).map(Binary.fromHex),
            u32.enc(7),
            u8.enc(1),
          ])
        )
      )
    ).toEqual({
      ...common,
      apis: [["0xdf6acb689907609b", 5]],
      transactionVersion: 7,
      stateVersion: 1,
      systemVersion: 1,
    });
    expect(
      await remoteRuntime(
        Binary.toHex(
          mergeUint8([...coreVersion(3).map(Binary.fromHex), u32.enc(7)])
        )
      )
    ).toEqual({
      ...common,
      apis: [["0xdf6acb689907609b", 3]],
      transactionVersion: 7,
      stateVersion: 0,
      systemVersion: 0,
    });
    expect(
      await remoteRuntime(
        Binary.toHex(mergeUint8(coreVersion(2).map(Binary.fromHex)))
      )
    ).toEqual({
      ...common,
      apis: [["0xdf6acb689907609b", 2]],
      transactionVersion: 1,
      stateVersion: 0,
      systemVersion: 0,
    });
  });

  test("state_getMetadata returns the metadata bytes without their length prefix", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(await rpc.request("state_getMetadata")).toBe(
      Binary.toHex(Binary.fromText("metadata"))
    );
    expect(await rpc.request("state_getMetadata", [world.remote.tip])).toBe(
      Binary.toHex(Binary.fromText(`meta${FORK_HEIGHT - 1}`))
    );
  });
});

describe("state_getKeysPaged", () => {
  const prefix: HexString = `0x${"aa".repeat(32)}`;
  const sourceKeys = [
    prefix,
    `${prefix}01`,
    `${prefix}02`,
    `${prefix}03`,
    `${prefix}04`,
  ] as const;
  const setOnBlock: HexString = `${prefix}0150`;
  const outsidePrefix: HexString = `0x${"bb".repeat(32)}00`;
  const codeKey: HexString = "0x3a636f6465";
  const prefixKeys = [
    prefix,
    `${prefix}01`,
    setOnBlock,
    `${prefix}03`,
    `${prefix}04`,
  ];

  const forkWithKeys = async () => {
    const storage = new Map<HexString, Uint8Array>(
      [codeKey, ...sourceKeys, outsidePrefix].map((key) => [
        key,
        Binary.fromText(key),
      ])
    );
    const sortedKeys = [...storage.keys()].sort();
    const archiveReads: string[] = [];
    const source = {
      block: Promise.resolve({
        blockHash: `0x${"11".repeat(32)}`,
        header: makeHeader(FORK_HEIGHT, `0x${"00".repeat(32)}`),
        body: [],
      }),
      getStorage: async (key: HexString) => storage.get(key) ?? null,
      getStorageBatch: async (keys: HexString[]) =>
        keys.map((key) => storage.get(key) ?? null),
      getStorageDescendants: async (keyPrefix: HexString) =>
        Object.fromEntries(
          sortedKeys
            .filter((key) => key.startsWith(keyPrefix))
            .map((key) => [key, storage.get(key)!])
        ),
      getKeysPage: async (
        keyPrefix: HexString,
        startKey: HexString,
        count: number
      ) =>
        sortedKeys
          .filter((key) => key.startsWith(keyPrefix) && key > startKey)
          .slice(0, count),
      getChainSpecData: () => new Promise(() => {}),
      destroy: () => {},
      archive: new Proxy(
        {},
        {
          get: (_, method: string) => async () => {
            archiveReads.push(method);
            throw new Error("remote node unavailable");
          },
        }
      ),
    } as unknown as Source;
    const chain = createChain(
      source,
      {
        getRuntimeVersion: async () => runtime,
        runRuntimeCall: () => new Promise(() => {}),
      } as unknown as Executor,
      pino({ level: "silent" })
    );
    const hash = await firstValueFrom(chain.finalized$);
    chain.setStorage(hash, {
      [setOnBlock]: new Uint8Array([1]),
      [`${prefix}02`]: null,
    });

    const provider = createServer(
      {
        source,
        chain,
        txPool: {} as TxPool,
        newBlock: async () => hash,
        getOptions: () => ({} as never),
        changeOptions: () => {},
        xcm: { pushDmp: () => {}, pushUmp: () => {}, pushHrmp: () => {} },
      },
      {}
    );
    return { rpc: connect(provider), hash, archiveReads };
  };

  test("pages through the block's keys under the prefix in order", async () => {
    const { rpc, hash } = await forkWithKeys();

    const firstPage = await rpc.request("state_getKeysPaged", [
      prefix,
      3,
      null,
      null,
    ]);
    expect(firstPage).toEqual(prefixKeys.slice(0, 3));
    expect(
      await rpc.request("state_getKeysPaged", [
        prefix,
        3,
        firstPage.at(-1),
        hash,
      ])
    ).toEqual(prefixKeys.slice(3));
  });

  test("an explicit start key is excluded, even when no value is stored at it", async () => {
    const { rpc } = await forkWithKeys();

    expect(
      await rpc.request("state_getKeysPaged", [prefix, 10, prefix])
    ).toEqual(prefixKeys.slice(1));
    expect(
      await rpc.request("state_getKeysPaged", [prefix, 10, `${prefix}0110`])
    ).toEqual(prefixKeys.slice(2));
  });

  test("a start key before the prefix starts at the prefix, one past it lists nothing", async () => {
    const { rpc } = await forkWithKeys();

    expect(
      await rpc.request("state_getKeysPaged", [prefix, 10, "0x00"])
    ).toEqual(prefixKeys);
    expect(
      await rpc.request("state_getKeysPaged", [prefix, 10, "0xbb"])
    ).toEqual([]);
  });

  test("keys are read as a node reads storage keys, and no prefix lists every key", async () => {
    const { rpc } = await forkWithKeys();
    const everyKey = [codeKey, ...prefixKeys, outsidePrefix];

    expect(
      await rpc.request("state_getKeysPaged", [
        prefix.toUpperCase().replace("0X", "0x"),
        10,
        `${prefix}01`.toUpperCase().replace("0X", "0x"),
      ])
    ).toEqual(prefixKeys.slice(2));
    expect(await rpc.request("state_getKeysPaged", [null, 10, null])).toEqual(
      everyKey
    );
    expect(await rpc.request("state_getKeysPaged", ["0x", 10, null])).toEqual(
      everyKey
    );
    expect(await rpc.request("state_getKeysPaged", [prefix, 0, null])).toEqual(
      []
    );
  });

  test("count must be a whole number of at most 1000", async () => {
    const { rpc } = await forkWithKeys();

    for (const count of [-1, 1.5, "10", null, undefined])
      expect(
        (await rpc.response("state_getKeysPaged", [prefix, count])).error?.code
      ).toBe(-32602);
    expect(
      (await rpc.response("state_getKeysPaged", [prefix, 1001])).error
    ).toMatchObject({
      code: 4002,
      message: "count exceeds maximum value. value: 1001, max: 1000",
    });
  });

  test("keys of a block outside the fork are an error, not a remote read", async () => {
    const { rpc, archiveReads } = await forkWithKeys();

    expect(
      (
        await rpc.response("state_getKeysPaged", [
          prefix,
          10,
          null,
          `0x${"22".repeat(32)}`,
        ])
      ).error?.code
    ).toBe(4003);
    expect(archiveReads).toEqual([]);
  });

  test("rpc_methods lists state_getKeysPaged", async () => {
    const { rpc } = await forkWithKeys();

    expect((await rpc.request("rpc_methods")).methods).toContain(
      "state_getKeysPaged"
    );
  });
});

describe("legacy system_* methods", () => {
  test("system methods describe the forked chain", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(await rpc.request("system_chain")).toBe("Bittensor");
    expect(await rpc.request("system_name")).toBe("forklift");
    expect(await rpc.request("system_properties")).toEqual({
      tokenSymbol: "TAO",
      tokenDecimals: 9,
      ss58Format: 42,
    });
    expect(await rpc.request("system_health")).toEqual({
      peers: 0,
      isSyncing: false,
      shouldHavePeers: false,
    });
  });

  test("rpc_methods lists the legacy methods", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    const { methods } = await rpc.request("rpc_methods");
    expect(methods).toContain("chain_subscribeNewHeads");
    expect(methods).toContain("chain_unsubscribeNewHeads");
    expect(methods).toContain("author_unwatchExtrinsic");
  });
});

describe("system_accountNextIndex", () => {
  test("counts the account's ready transactions at best after its on-chain nonce", async () => {
    const world = createWorld({ withTxPool: true });
    const rpc = connect(world.provider);
    const account = new Uint8Array(32).fill(42);
    const nonceTag = (nonce: number) => mergeUint8([account, u32.enc(nonce)]);
    world.runtimeCalls.AccountNonceApi_account_nonce = () => u32Hex(7);
    const pooledNonces: Record<HexString, number> = {
      "0x0407": 7,
      "0x0408": 8,
      "0x040a": 10,
    };
    await answerValidations(world, (tx) => {
      const nonce = pooledNonces[tx]!;
      return validTx([nonceTag(nonce)], nonce > 7 ? [nonceTag(nonce - 1)] : []);
    });
    const address = AccountId().dec(account);

    expect(await rpc.request("system_accountNextIndex", [address])).toBe(7);
    for (const tx of ["0x0408", "0x040a", "0x0407"])
      await rpc.request("author_submitExtrinsic", [tx]);
    expect(await rpc.request("system_accountNextIndex", [address])).toBe(9);
    world.txPool.destroy();
  });

  test("ignores a pooled transaction that waits on a tag nothing provides", async () => {
    const world = createWorld({ withTxPool: true });
    const rpc = connect(world.provider);
    const account = new Uint8Array(32).fill(42);
    world.runtimeCalls.AccountNonceApi_account_nonce = () => u32Hex(7);
    await answerValidations(world, () =>
      validTx([mergeUint8([account, u32.enc(7)])], [Binary.fromHex("0xcafe")])
    );

    await rpc.request("author_submitExtrinsic", ["0x0407"]);

    expect(
      await rpc.request("system_accountNextIndex", [AccountId().dec(account)])
    ).toBe(7);
    world.txPool.destroy();
  });
});

describe("legacy subscriptions", () => {
  test("head subscriptions start from the current head, then follow new, best and finalized blocks", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const all = await rpc.request("chain_subscribeAllHeads");
    const best = await rpc.request("chain_subscribeNewHeads");
    const finalized = await rpc.request("chain_subscribeFinalizedHeads");

    const a = world.addBlock(world.forkBase.hash);
    const b = world.addBlock(a);
    world.setBest(b);
    world.finalize(b);

    const hashes = (sub: string) =>
      rpc.notifications(sub).map(({ result }) => reencodedHash(result));
    expect(rpc.notifications(all).map(({ method }) => method)).toEqual([
      "chain_allHead",
      "chain_allHead",
      "chain_allHead",
    ]);
    expect(hashes(all)).toEqual([world.forkBase.hash, a, b]);
    expect(hashes(best)).toEqual([world.forkBase.hash, b]);
    expect(hashes(finalized)).toEqual([world.forkBase.hash, b]);
  });

  test("state_subscribeStorage sends a snapshot, then only changed keys", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const sub = await rpc.request("state_subscribeStorage", [
      [NUMBER_KEY, OTHER_KEY],
    ]);
    await settle(() => rpc.notifications(sub).length === 1);

    const next = world.addBlock(world.forkBase.hash);
    world.setBest(next);
    await settle(() => rpc.notifications(sub).length === 2);

    expect(rpc.notifications(sub)).toEqual([
      {
        method: "state_storage",
        result: {
          block: world.forkBase.hash,
          changes: [
            [NUMBER_KEY, u32Hex(FORK_HEIGHT)],
            [OTHER_KEY, "0xaa"],
          ],
        },
      },
      {
        method: "state_storage",
        result: {
          block: next,
          changes: [[NUMBER_KEY, u32Hex(FORK_HEIGHT + 1)]],
        },
      },
    ]);
  });

  test("state_subscribeStorage skips a head it cannot read and diffs the next one against the last snapshot", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const sub = await rpc.request("state_subscribeStorage", [[OTHER_KEY]]);
    await settle(() => rpc.notifications(sub).length === 1);

    const readStorage = world.chain.getStorageBatch;
    world.chain.getStorageBatch = async () => {
      throw new Error("upstream socket reset");
    };
    const unreadable = world.addBlock(world.forkBase.hash, {
      values: { [OTHER_KEY]: "0xbb" },
    });
    world.setBest(unreadable);
    await Bun.sleep(5);
    world.chain.getStorageBatch = readStorage;
    const next = world.addBlock(unreadable);
    world.setBest(next);
    await settle(() => rpc.notifications(sub).length === 2);

    expect(rpc.notifications(sub).map(({ result }) => result)).toEqual([
      { block: world.forkBase.hash, changes: [[OTHER_KEY, "0xaa"]] },
      { block: next, changes: [[OTHER_KEY, "0xbb"]] },
    ]);
    expect(await rpc.request("state_unsubscribeStorage", [sub])).toBe(true);
  });

  test("state_subscribeStorage without keys is rejected", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(
      (await rpc.response("state_subscribeStorage", [[]])).error?.code
    ).toBe(-32602);
  });

  test("state_subscribeRuntimeVersion sends the current runtime once", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const sub = await rpc.request("state_subscribeRuntimeVersion");
    world.setBest(world.addBlock(world.forkBase.hash));

    expect(rpc.notifications(sub)).toHaveLength(1);
    expect(rpc.notifications(sub)[0]).toMatchObject({
      method: "state_runtimeVersion",
      result: { specName: "node-subtensor", specVersion: 498 },
    });
  });

  test("state_subscribeRuntimeVersion compares runtimes by value", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const sub = await rpc.request("state_subscribeRuntimeVersion");

    const same = world.addBlock(world.forkBase.hash);
    world.chain.getBlock(same)!.runtime = structuredClone(runtime);
    world.setBest(same);
    const upgraded = world.addBlock(same);
    world.chain.getBlock(upgraded)!.runtime = { ...runtime, specVersion: 499 };
    world.setBest(upgraded);

    expect(
      rpc.notifications(sub).map(({ result }) => result.specVersion)
    ).toEqual([498, 499]);
  });

  test("unsubscribe stops notifications and only matches its own kind", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const sub = await rpc.request("chain_subscribeAllHeads");

    expect(await rpc.request("chain_unsubscribeNewHeads", [sub])).toBe(false);
    expect(await rpc.request("chain_unsubscribeAllHeads", [sub])).toBe(true);
    expect(await rpc.request("chain_unsubscribeAllHeads", [sub])).toBe(false);
    world.addBlock(world.forkBase.hash);

    expect(rpc.notifications(sub)).toHaveLength(1);
  });

  test("disconnecting tears down the connection's subscriptions", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const sub = await rpc.request("chain_subscribeAllHeads");
    rpc.disconnect();
    world.addBlock(world.forkBase.hash);

    expect(rpc.notifications(sub)).toHaveLength(1);
  });

  test("a subscription still opening when the client disconnects is torn down", async () => {
    const world = createWorld();
    const connection = world.provider(() => {});
    connection.send({
      jsonrpc: "2.0",
      id: 1,
      method: "chain_subscribeAllHeads",
      params: [],
    });
    connection.disconnect();
    await Bun.sleep(1);

    expect(world.newBlocks$.observed).toBe(false);
  });
});

describe("legacy author_* methods", () => {
  const transfer = Binary.toHex(Binary.fromText("signed transfer"));

  test("author_submitExtrinsic pools the extrinsic and returns its hash", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    expect(await rpc.request("author_submitExtrinsic", [transfer])).toBe(
      Binary.toHex(Blake2256(Binary.fromHex(transfer)))
    );
    expect(world.submitted.map(Binary.toHex)).toEqual([transfer]);
  });

  test("invalid extrinsics are rejected before entering the pool", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    for (const method of [
      "author_submitExtrinsic",
      "author_submitAndWatchExtrinsic",
    ]) {
      expect((await rpc.response(method, ["0xff00"])).error).toEqual({
        code: 1010,
        message: "Invalid Transaction",
        data: "Transaction has a bad signature",
      });
      expect((await rpc.response(method, ["0xfe00"])).error).toEqual({
        code: 1011,
        message: "Unknown Transaction Validity",
        data: "CannotLookup",
      });
    }
    expect(world.submitted).toEqual([]);
  });

  test("validity errors carry the node's error data", async () => {
    const world = createWorld({ withTxPool: true });
    const rpc = connect(world.provider);
    const rejections: Record<HexString, unknown> = {
      "0x0401": Enum("Invalid", Enum("Stale")),
      "0x0402": Enum("Invalid", Enum("Call")),
      "0x0403": Enum("Invalid", Enum("Custom", 3)),
      "0x0404": Enum("Unknown", Enum("NoUnsignedValidator")),
      "0x0405": Enum("Unknown", Enum("Custom", 7)),
    };
    await answerValidations(world, (tx) => ({
      success: false,
      value: rejections[tx],
    }));

    const errors = [];
    for (const tx of Object.keys(rejections))
      errors.push((await rpc.response("author_submitExtrinsic", [tx])).error);

    expect(errors).toEqual([
      {
        code: 1010,
        message: "Invalid Transaction",
        data: "Transaction is outdated",
      },
      {
        code: 1010,
        message: "Invalid Transaction",
        data: "Transaction call is not expected",
      },
      { code: 1010, message: "Invalid Transaction", data: "Custom error: 3" },
      {
        code: 1011,
        message: "Unknown Transaction Validity",
        data: "NoUnsignedValidator",
      },
      {
        code: 1011,
        message: "Unknown Transaction Validity",
        data: "Custom(7)",
      },
    ]);
    world.txPool.destroy();
  });

  test("extrinsics that are not whole hex bytes are rejected as invalid params", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);

    for (const method of [
      "author_submitExtrinsic",
      "author_submitAndWatchExtrinsic",
    ])
      for (const extrinsic of ["0x04z7", "0x407", "0x", "0407", 42, undefined])
        expect((await rpc.response(method, [extrinsic])).error?.code).toBe(
          -32602
        );
    expect(world.submitted).toEqual([]);
  });

  test("author_submitExtrinsic accepts an extrinsic of several megabytes", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const runtimeUpgrade: HexString = `0x${"ab".repeat(2_972_609)}`;

    expect(
      (await rpc.response("author_submitExtrinsic", [runtimeUpgrade])).error
    ).toBeUndefined();
    expect(world.submitted.map(Binary.toHex)).toEqual([runtimeUpgrade]);
  });

  test("author_submitAndWatchExtrinsic reports ready, inBlock, retracted and finalized", async () => {
    const world = createWorld();
    const rpc = connect(world.provider);
    const sub = await rpc.request("author_submitAndWatchExtrinsic", [transfer]);

    const body = [Binary.fromHex(transfer)];
    const losing = world.addBlock(world.forkBase.hash, { body });
    const winning = world.addBlock(world.forkBase.hash, { body });
    world.addBlock(winning);
    world.finalize(winning);
    world.addBlock(winning, { body });

    expect(rpc.notifications(sub)).toEqual(
      [
        "ready",
        { inBlock: losing },
        { inBlock: winning },
        { retracted: losing },
        { finalized: winning },
      ].map((result) => ({ method: "author_extrinsicUpdate", result }))
    );
    expect(await rpc.request("author_unwatchExtrinsic", [sub])).toBe(false);
  });

  test("author_submitAndWatchExtrinsic retracts every pruned inclusion before reporting invalid", async () => {
    const world = createWorld({ withTxPool: true });
    const rpc = connect(world.provider);
    await answerValidations(world, (_tx, at) =>
      at === world.forkBase.hash ? validTx([]) : staleTx
    );
    const sub = await rpc.request("author_submitAndWatchExtrinsic", ["0x0407"]);

    const body = [Binary.fromHex("0x0407")];
    const losingA = world.addBlock(world.forkBase.hash, { body });
    const losingB = world.addBlock(world.forkBase.hash, { body });
    const winning = world.addBlock(world.forkBase.hash);
    await world.txPool.getTxsForBlock(world.chain.getBlock(winning)!);
    world.finalize(winning);
    await settle(() => rpc.notifications(sub).length === 6);

    expect(rpc.notifications(sub).map(({ result }) => result)).toEqual([
      "ready",
      { inBlock: losingA },
      { inBlock: losingB },
      { retracted: losingA },
      { retracted: losingB },
      "invalid",
    ]);
    world.txPool.destroy();
  });

  test("extrinsics are pooled while a block is being built but not yet published", async () => {
    const world = createWorld({ withTxPool: true });
    const rpc = connect(world.provider);
    await answerValidations(world, (tx) => validTx([Binary.fromHex(tx)]));
    world.forkBase.children.push(`0x${"bb".repeat(32)}`);

    expect(await rpc.request("author_submitExtrinsic", ["0x0407"])).toBe(
      Binary.toHex(Blake2256(Binary.fromHex("0x0407")))
    );
    const sub = await rpc.request("author_submitAndWatchExtrinsic", ["0x0408"]);
    await settle(() => rpc.notifications(sub).length === 1);

    expect(rpc.notifications(sub).map(({ result }) => result)).toEqual([
      "ready",
    ]);
    expect(
      (await world.txPool.getTxsForBlock(world.forkBase)).map(Binary.toHex)
    ).toEqual(["0x0407", "0x0408"]);
    world.txPool.destroy();
  });

  test("a block published while the pool admits a transaction still carries it", async () => {
    const world = createWorld({ withTxPool: true });
    await answerValidations(world, (tx) => validTx([Binary.fromHex(tx)]));

    const missedBy: number[] = [];
    for (let ticks = 0; ticks < 20; ticks++) {
      const tx = new Uint8Array([4, ticks]);
      const admitted = world.txPool.addTx(tx);
      for (let i = 0; i < ticks; i++) await Promise.resolve();
      const child = world.chain.getBlock(world.addBlock(world.forkBase.hash))!;
      await admitted;

      if (!(await world.txPool.getTxsForBlock(child)).includes(tx))
        missedBy.push(ticks);
    }

    expect(missedBy).toEqual([]);
    world.txPool.destroy();
  });

  test("author_submitAndWatchExtrinsic closes without updates when the pool refuses the extrinsic", async () => {
    const world = createWorld();
    world.txPool.addTx = async () => {
      throw new Error("pool unavailable");
    };
    const rpc = connect(world.provider);

    const sub = await rpc.request("author_submitAndWatchExtrinsic", [transfer]);
    await Bun.sleep(5);

    expect(rpc.notifications(sub)).toEqual([]);
    expect(await rpc.request("author_unwatchExtrinsic", [sub])).toBe(false);
  });

  test("author_submitAndWatchExtrinsic ends with invalid once the pool drops a transaction no block includes", async () => {
    const world = createWorld({ withTxPool: true });
    const rpc = connect(world.provider);
    await answerValidations(world, (_tx, at) =>
      at === world.forkBase.hash ? validTx([Binary.fromHex("0xab")]) : staleTx
    );
    const sub = await rpc.request("author_submitAndWatchExtrinsic", ["0x0407"]);

    const next = world.addBlock(world.forkBase.hash);
    world.setBest(next);
    world.finalize(next);
    await settle(() => rpc.notifications(sub).length === 2);

    expect(rpc.notifications(sub).map(({ result }) => result)).toEqual([
      "ready",
      "invalid",
    ]);
    expect(await rpc.request("author_unwatchExtrinsic", [sub])).toBe(false);
    world.txPool.destroy();
  });
});
