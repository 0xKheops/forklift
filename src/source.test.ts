import { blockHeader } from "@polkadot-api/substrate-bindings";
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

type Reply = { result: unknown } | { error: { code: number; message: string } };

const fakeRemote = (
  reply: (method: string, subscription: string) => Reply,
  notify: (method: string, params: any[]) => unknown[] = () => []
) => {
  const results: Record<string, unknown> = {
    rpc_methods: {
      methods: [
        "archive_v1_header",
        "archive_v1_body",
        "archive_v1_storage",
        "state_getKeysPaged",
      ],
    },
    archive_v1_header: header,
    archive_v1_body: [],
  };
  return Bun.serve({
    port: 0,
    fetch: (request, server) =>
      server.upgrade(request) ? undefined : new Response(null, { status: 400 }),
    websocket: {
      message(socket, message) {
        const { id, method, params } = JSON.parse(String(message));
        socket.send(
          JSON.stringify({
            jsonrpc: "2.0",
            id,
            ...(method in results
              ? { result: results[method] }
              : reply(method, `${id}`)),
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

const remoteFailingKeysPaged = (error: { code: number; message: string }) =>
  fakeRemote(() => ({ error }));

const remoteAnsweringSingleKeyStorage = (
  values: Record<HexString, HexString>
) =>
  fakeRemote(
    (_, subscription) => ({ result: subscription }),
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

  const sourceFailingKeysPaged = (error: { code: number; message: string }) => {
    const remote = remoteFailingKeysPaged(error);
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

  test("reports a remote without the method as unsupported", async () => {
    const source = sourceFailingKeysPaged({
      code: -32601,
      message: "Method not found",
    });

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
