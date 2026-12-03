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

const remoteFailingKeysPaged = (error: { code: number; message: string }) => {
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
        const { id, method } = JSON.parse(String(message));
        socket.send(
          JSON.stringify(
            method === "state_getKeysPaged"
              ? { jsonrpc: "2.0", id, error }
              : { jsonrpc: "2.0", id, result: results[method] }
          )
        );
      },
    },
  });
};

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
