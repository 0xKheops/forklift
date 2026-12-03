import { Blake2256, blockHeader } from "@polkadot-api/substrate-bindings";
import { RpcError } from "@polkadot-api/substrate-client";
import { afterEach, describe, expect, test } from "bun:test";
import pino from "pino";
import { Binary, Enum, type HexString } from "polkadot-api";
import { firstValueFrom } from "rxjs";
import { createChain, type Chain } from "./chain";
import type { Executor, RuntimeVersion } from "./executor/interface";
import { forklift } from "./forklift";
import {
  forkliftSource,
  KeysPageUnsupportedError,
  wsSource,
  type Source,
} from "./source";
import { KEYS_PAGE_SIZE } from "./source-keys";

const blockHash: HexString = `0x${"11".repeat(32)}`;
const header = Binary.toHex(
  blockHeader.enc({
    parentHash: `0x${"00".repeat(32)}`,
    number: 1,
    stateRoot: `0x${"00".repeat(32)}`,
    extrinsicRoot: `0x${"00".repeat(32)}`,
    digests: [],
  })
);

const legacyHeader = {
  parentHash: `0x${"00".repeat(32)}`,
  number: "0x1",
  stateRoot: `0x${"00".repeat(32)}`,
  extrinsicsRoot: `0x${"00".repeat(32)}`,
  digest: { logs: [] },
};

type RemoteError = { code: number; message: string; data?: unknown };
type Reply = { result: unknown } | { error: RemoteError };

const archiveMethods = [
  "archive_v1_header",
  "archive_v1_body",
  "archive_v1_storage",
  "state_getKeysPaged",
];

const fakeRemote = (
  reply: (
    method: string,
    subscription: string,
    params: any[]
  ) => Reply | Promise<Reply>,
  notify: (method: string, params: any[]) => unknown[] = () => [],
  methods = archiveMethods
) => {
  const results: Record<string, unknown> = {
    rpc_methods: { methods },
    archive_v1_header: header,
    archive_v1_body: [],
    chain_getHeader: legacyHeader,
    chain_getBlock: { block: { header: legacyHeader, extrinsics: [] } },
    chain_getBlockHash: Binary.toHex(Blake2256(Binary.fromHex(header))),
  };
  return Bun.serve({
    port: 0,
    fetch: (request, server) =>
      server.upgrade(request) ? undefined : new Response(null, { status: 400 }),
    websocket: {
      async message(socket, message) {
        const { id, method, params } = JSON.parse(String(message));
        socket.send(
          JSON.stringify({
            jsonrpc: "2.0",
            id,
            ...(method in results
              ? { result: results[method] }
              : await reply(method, `${id}`, params)),
          })
        );
        for (const result of notify(method, params))
          socket.send(
            JSON.stringify({
              jsonrpc: "2.0",
              method: `${method}Event`,
              params: { subscription: `${id}`, result },
            })
          );
      },
    },
  });
};

const remoteFailingKeysPaged = (error: RemoteError) =>
  fakeRemote(() => ({ error }));

const methodNotFound = { code: -32601, message: "Method not found" };

const remoteAnsweringSingleKeyStorage = (
  values: Record<HexString, HexString>
) =>
  fakeRemote(
    (method, subscription) =>
      method === "state_queryStorageAt"
        ? { error: methodNotFound }
        : { result: subscription },
    (method, [, items]) =>
      method === "archive_v1_storage" && items.length === 1
        ? [
            ...items
              .filter(({ key }: { key: HexString }) => key in values)
              .map(({ key }: { key: HexString }) => ({
                event: "storage",
                key,
                value: values[key],
              })),
            { event: "storageDone" },
          ]
        : []
  );

describe("wsSource.getKeysPage", () => {
  const cleanups: Array<() => void> = [];
  afterEach(() => cleanups.splice(0).forEach((cleanup) => cleanup()));

  const sourceOf = (remote: ReturnType<typeof fakeRemote>) => {
    const source: Source = wsSource(`ws://localhost:${remote.port}`, {
      atBlock: blockHash,
      logger: pino({ level: "silent" }),
    });
    cleanups.push(() => {
      source.destroy();
      remote.stop(true);
    });
    return source;
  };
  const sourceFailingKeysPaged = (error: RemoteError) =>
    sourceOf(remoteFailingKeysPaged(error));

  const rateLimited = {
    code: -32004,
    message: "RPC work limit exceeded",
    data: { retry_after_ms: 10 },
  };

  test("retries a rate limited request after the delay the remote asks for", async () => {
    let requests = 0;
    const source = sourceOf(
      fakeRemote((method) =>
        method === "state_getKeysPaged" && ++requests < 3
          ? { error: rateLimited }
          : { result: ["0xaa01"] }
      )
    );

    expect(await source.getKeysPage!("0xaa", "0xaa", 10)).toEqual(["0xaa01"]);
    expect(requests).toBe(3);
  });

  test("backs off longer each time a rate limit names no delay", async () => {
    const requests: number[] = [];
    const source = sourceOf(
      fakeRemote((method) =>
        method === "state_getKeysPaged" && requests.push(performance.now()) < 3
          ? { error: { code: -32999, message: "RPC rate limit exceeded" } }
          : { result: ["0xaa01"] }
      )
    );

    expect(await source.getKeysPage!("0xaa", "0xaa", 10)).toEqual(["0xaa01"]);
    const [first, second, third] = requests as [number, number, number];
    expect(second - first).toBeGreaterThanOrEqual(450);
    expect(third - second).toBeGreaterThanOrEqual(950);
  });

  test("waits at most 8 s however long the remote asks", async () => {
    const retryDelays = new Set<unknown>([3_600_000, "soon", 8_000, 1_000]);
    const delays: unknown[] = [];
    const setTimeoutBefore = globalThis.setTimeout;
    globalThis.setTimeout = ((handler: () => void, ms: unknown) => {
      if (!retryDelays.has(ms)) return setTimeoutBefore(handler, ms as number);
      delays.push(ms);
      return setTimeoutBefore(handler, 0);
    }) as typeof setTimeout;
    let requests = 0;
    const source = sourceOf(
      fakeRemote((method) =>
        method === "state_getKeysPaged" && ++requests < 3
          ? {
              error: {
                ...rateLimited,
                data: { retry_after_ms: requests === 1 ? 3_600_000 : "soon" },
              },
            }
          : { result: ["0xaa01"] }
      )
    );

    try {
      expect(await source.getKeysPage!("0xaa", "0xaa", 10)).toEqual(["0xaa01"]);
    } finally {
      globalThis.setTimeout = setTimeoutBefore;
    }
    expect(delays).toEqual([8_000, 1_000]);
  });

  test("gives up on a remote that stays rate limited", async () => {
    let requests = 0;
    const source = sourceOf(
      fakeRemote(() => (requests++, { error: rateLimited }))
    );

    const error = await source.getKeysPage!("0xaa", "0xaa", 10).catch(
      (error: unknown) => error
    );

    expect(error).toMatchObject({ code: -32004 });
    expect(requests).toBe(11);
  });

  test("reports a remote without the method as unsupported", async () => {
    const source = sourceFailingKeysPaged(methodNotFound);

    await expect(
      source.getKeysPage!("0xaa", "0xaa", 10)
    ).rejects.toBeInstanceOf(KeysPageUnsupportedError);
  });

  test("passes other remote errors through", async () => {
    const source = sourceFailingKeysPaged({
      code: -32000,
      message: "Temporarily overloaded",
    });

    const error = await source.getKeysPage!("0xaa", "0xaa", 10).catch(
      (error: unknown) => error
    );

    expect(error).toBeInstanceOf(RpcError);
    expect(error).not.toBeInstanceOf(KeysPageUnsupportedError);
  });
});

describe("wsSource.getStorageBatch", () => {
  const cleanups: Array<() => void> = [];
  afterEach(() => cleanups.splice(0).forEach((cleanup) => cleanup()));

  test("reads values in bulk, 200 keys per request, in the order asked", async () => {
    const keys = Array.from(
      { length: 450 },
      (_, i): HexString => `0xaa${i.toString(16).padStart(4, "0")}`
    );
    const requests: string[] = [];
    const remote = fakeRemote((method, _, params) => {
      requests.push(`${method} ${params[0]?.length}`);
      if (method !== "state_queryStorageAt") return { error: methodNotFound };
      const [requested, at] = params as [HexString[], HexString];
      return {
        result: [
          {
            block: at,
            changes: requested
              .toReversed()
              .map((key) => [key, key.endsWith("1") ? null : key]),
          },
        ],
      };
    });
    const source = wsSource(`ws://localhost:${remote.port}`, {
      atBlock: blockHash,
      logger: pino({ level: "silent" }),
    });
    cleanups.push(() => {
      source.destroy();
      remote.stop(true);
    });

    const values = await source.getStorageBatch(keys.toReversed());

    expect(values.map((value) => value && Binary.toHex(value))).toEqual(
      keys.toReversed().map((key) => (key.endsWith("1") ? null : key))
    );
    expect(requests.toSorted()).toEqual([
      "state_queryStorageAt 200",
      "state_queryStorageAt 200",
      "state_queryStorageAt 50",
    ]);
  });

  test("reads keys given in any hex case from a remote that answers in lowercase", async () => {
    const remote = fakeRemote((method, _, params) => {
      if (method !== "state_queryStorageAt") return { error: methodNotFound };
      const [requested, at] = params as [HexString[], HexString];
      const lowercase = [...new Set(requested.map((key) => key.toLowerCase()))];
      return {
        result: [
          {
            block: at,
            changes: lowercase.map((key) => [
              key,
              key === "0xaabb" ? key : null,
            ]),
          },
        ],
      };
    });
    const source = wsSource(`ws://localhost:${remote.port}`, {
      atBlock: blockHash,
      logger: pino({ level: "silent" }),
    });
    cleanups.push(() => {
      source.destroy();
      remote.stop(true);
    });

    const values = await source.getStorageBatch([
      "0xAABB",
      "0xcc",
      "0xaabb",
      "0xAaBb",
    ]);

    expect(values.map((value) => value && Binary.toHex(value))).toEqual([
      "0xaabb",
      null,
      "0xaabb",
      "0xaabb",
    ]);
  });

  test("reads a key the bulk answer leaves out on its own", async () => {
    const requests: string[] = [];
    const remote = fakeRemote(
      (method, subscription, params) => {
        requests.push(method);
        if (method === "state_queryStorageAt") {
          const [, at] = params as [HexString[], HexString];
          return { result: [{ block: at, changes: [["0xaa01", "0x01"]] }] };
        }
        return { result: subscription };
      },
      (method, [, items]) =>
        method === "archive_v1_storage"
          ? [
              ...items.map(({ key }: { key: HexString }) => ({
                event: "storage",
                key,
                value: "0x02",
              })),
              { event: "storageDone" },
            ]
          : []
    );
    const source = wsSource(`ws://localhost:${remote.port}`, {
      atBlock: blockHash,
      logger: pino({ level: "silent" }),
    });
    cleanups.push(() => {
      source.destroy();
      remote.stop(true);
    });

    const values = await source.getStorageBatch(["0xaa01", "0xaa02"]);

    expect(values.map((value) => value && Binary.toHex(value))).toEqual([
      "0x01",
      "0x02",
    ]);
    expect(requests.filter((method) => method !== "rpc_methods")).toEqual([
      "state_queryStorageAt",
      "archive_v1_storage",
    ]);
  }, 2000);

  test("reads each key on its own when the remote answers single keys only", async () => {
    const remote = remoteAnsweringSingleKeyStorage({
      "0xaa01": "0x01",
      "0xaa03": "0x03",
    });
    const source = wsSource(`ws://localhost:${remote.port}`, {
      atBlock: blockHash,
      logger: pino({ level: "silent" }),
    });
    cleanups.push(() => {
      source.destroy();
      remote.stop(true);
    });

    expect(
      await source.getStorageBatch(["0xaa03", "0xaa02", "0xaa01"])
    ).toEqual([new Uint8Array([3]), null, new Uint8Array([1])]);
  }, 2000);
});

describe("wsSource on a remote without archive methods", () => {
  test("retries a rate limited value read", async () => {
    let reads = 0;
    const remote = fakeRemote(
      (method, subscription) =>
        method !== "state_getStorage"
          ? { result: subscription }
          : ++reads < 2
            ? { error: { code: -32999, message: "RPC rate limit exceeded" } }
            : { result: "0x01" },
      (method) =>
        method === "chain_subscribeFinalizedHeads" ? [legacyHeader] : [],
      ["chain_getHeader", "chain_getBlock", "state_getStorage"]
    );
    const source = wsSource(`ws://localhost:${remote.port}`, {
      atBlock: blockHash,
      logger: pino({ level: "silent" }),
    });

    try {
      expect(await source.getStorage("0xaa01")).toEqual(new Uint8Array([1]));
      expect(reads).toBe(2);
    } finally {
      source.destroy();
      remote.stop(true);
    }
  }, 3000);

  test("reads values with the methods of the endpoint it fails over to", async () => {
    const pruned = fakeRemote(
      (method, subscription) =>
        method === "state_getStorage"
          ? { result: "0x01" }
          : { result: subscription },
      (method) =>
        method === "chain_subscribeFinalizedHeads" ? [legacyHeader] : [],
      ["chain_getHeader", "chain_getBlock", "state_getStorage"]
    );
    const archive = remoteAnsweringSingleKeyStorage({ "0xaa01": "0x02" });
    const source = wsSource(
      [`ws://localhost:${pruned.port}`, `ws://localhost:${archive.port}`],
      { atBlock: blockHash, logger: pino({ level: "silent" }) }
    );

    try {
      expect(await source.getStorage("0xaa01")).toEqual(new Uint8Array([1]));
      pruned.stop(true);
      await Bun.sleep(1500);
      expect(await source.getStorage("0xaa01")).toEqual(new Uint8Array([2]));
    } finally {
      source.destroy();
      archive.stop(true);
    }
  }, 5000);

  test("stops sending a batch's queued reads once one of them fails", async () => {
    let reads = 0;
    const remote = fakeRemote(
      async (method, subscription) => {
        if (method === "state_queryStorageAt") return { error: methodNotFound };
        if (method !== "state_getStorage") return { result: subscription };
        reads++;
        await Bun.sleep(5);
        return { error: { code: 4003, message: "State already discarded" } };
      },
      (method) =>
        method === "chain_subscribeFinalizedHeads" ? [legacyHeader] : [],
      ["chain_getHeader", "chain_getBlock", "state_getStorage"]
    );
    const source = wsSource(`ws://localhost:${remote.port}`, {
      atBlock: blockHash,
      logger: pino({ level: "silent" }),
    });
    const keys = Array.from(
      { length: 2_000 },
      (_, i): HexString => `0xaa${i.toString(16).padStart(4, "0")}`
    );

    try {
      await expect(source.getStorageBatch(keys)).rejects.toMatchObject({
        code: 4003,
      });
      await Bun.sleep(50);
      expect(reads).toBeLessThanOrEqual(128);
    } finally {
      source.destroy();
      remote.stop(true);
    }
  }, 5000);

  test("reads at most 64 keys on their own at a time across batches", async () => {
    let inFlight = 0;
    let mostInFlight = 0;
    const remote = fakeRemote(
      async (method, subscription) => {
        if (method === "state_queryStorageAt") return { error: methodNotFound };
        if (method !== "state_getStorage") return { result: subscription };
        mostInFlight = Math.max(mostInFlight, ++inFlight);
        await Bun.sleep(5);
        inFlight--;
        return { result: "0x01" };
      },
      (method) =>
        method === "chain_subscribeFinalizedHeads" ? [legacyHeader] : [],
      ["chain_getHeader", "chain_getBlock", "state_getStorage"]
    );
    const source = wsSource(`ws://localhost:${remote.port}`, {
      atBlock: blockHash,
      logger: pino({ level: "silent" }),
    });
    const batch = (from: number) =>
      source.getStorageBatch(
        Array.from(
          { length: 100 },
          (_, i): HexString => `0xaa${(from + i).toString(16).padStart(4, "0")}`
        )
      );

    try {
      await batch(0);
      const values = await Promise.all([batch(100), batch(200), batch(300)]);
      expect(values.flat()).toHaveLength(300);
      expect(mostInFlight).toBe(64);
    } finally {
      source.destroy();
      remote.stop(true);
    }
  }, 5000);
});

describe("forkliftSource", () => {
  const prefix: HexString = `0x${"aa".repeat(32)}`;
  const keys = Array.from(
    { length: KEYS_PAGE_SIZE * 2 + 5 },
    (_, i): HexString => `${prefix}${i.toString(16).padStart(8, "0")}`
  );
  const idleExecutor: Executor = {
    getRuntimeVersion: async () => ({}) as RuntimeVersion,
    runRuntimeCall: () => new Promise(() => {}),
    createProof: () => new Promise(() => {}),
    decodeProof: () => new Promise(() => {}),
  };

  const upstreamFork = () => {
    const storage = new Map<HexString, Uint8Array>([
      ["0x3a636f6465", new Uint8Array([0])],
      ...keys.map((key) => [key, new Uint8Array([1])] as const),
    ]);
    const calls = { keysPage: 0, descendants: 0 };
    const source: Source = {
      block: Promise.resolve({
        blockHash,
        header: blockHeader.dec(Binary.fromHex(header)),
        body: [],
      }),
      getStorage: async (key) => storage.get(key) ?? null,
      getStorageBatch: async (keys) =>
        keys.map((key) => storage.get(key) ?? null),
      getStorageDescendants: async (prefix) => {
        calls.descendants++;
        return Object.fromEntries(
          keys
            .filter((key) => key.startsWith(prefix))
            .map((key) => [key, storage.get(key)!])
        );
      },
      getKeysPage: async (prefix, startKey, count) => {
        calls.keysPage++;
        return keys
          .filter((key) => key.startsWith(prefix) && key > startKey)
          .slice(0, count);
      },
      getChainSpecData: () => new Promise(() => {}),
      destroy: () => {},
    };
    const upstream = forklift(source, {
      executor: idleExecutor,
      logger: null,
      buildBlockMode: Enum("manual"),
      finalizeMode: Enum("manual"),
    });
    return { calls, upstream };
  };

  const walk = async (chain: Chain, hash: HexString) => {
    const walked: HexString[] = [];
    for (
      let key = await chain.getNextKey(hash, prefix, prefix);
      key;
      key = await chain.getNextKey(hash, prefix, key)
    )
      walked.push(key);
    return walked;
  };

  test("lets a fork of a fork walk keys by page", async () => {
    const { calls, upstream } = upstreamFork();
    const subFork = createChain(
      forkliftSource(upstream),
      idleExecutor,
      pino({ level: "silent" })
    );
    const hash = await firstValueFrom(subFork.finalized$);

    expect(await subFork.getNextKey(hash, prefix, prefix)).toBe(keys[0]!);
    expect(calls).toEqual({ keysPage: 1, descendants: 0 });
    expect(await walk(subFork, hash)).toEqual(keys);
    expect(calls).toEqual({ keysPage: 3, descendants: 0 });
  });
});
