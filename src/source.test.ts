import { blockHeader } from "@polkadot-api/substrate-bindings";
import { RpcError } from "@polkadot-api/substrate-client";
import { afterEach, describe, expect, test } from "bun:test";
import pino from "pino";
import { Binary, type HexString } from "polkadot-api";
import { KeysPageUnsupportedError, wsSource, type Source } from "./source";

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
