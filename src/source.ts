import { blockHeader } from "@polkadot-api/substrate-bindings";
import {
  createClient,
  RpcError,
  type ChainSpecData,
  type SubstrateClient,
} from "@polkadot-api/substrate-client";
import { middleware } from "@polkadot-api/ws-middleware";
import { getWsProvider, SocketEvents } from "@polkadot-api/ws-provider";
import type { Logger } from "pino";
import { Binary, type BlockHeader, type HexString } from "polkadot-api";
import { mapObject } from "polkadot-api/utils";
import { firstValueFrom } from "rxjs";
import type { Chain } from "./chain";
import type { Forklift } from "./forklift";
import { createLogger } from "./logger";
import { chunk, limitConcurrency, mapConcurrently } from "./map-concurrently";

export interface Source {
  block: Promise<{
    blockHash: HexString;
    header: BlockHeader;
    body: Uint8Array[];
  }>;

  /** Get a single storage value */
  getStorage(key: HexString): Promise<Uint8Array | null>;

  /** Get multiple storage values */
  getStorageBatch(keys: HexString[]): Promise<(Uint8Array | null)[]>;

  /** Get all storage entries under a prefix */
  getStorageDescendants(
    prefix: HexString
  ): Promise<Record<HexString, Uint8Array>>;

  /**
   * Get the first `count` keys under `prefix` that sort strictly after
   * `startKey`, in ascending order, or all remaining keys if fewer exist.
   * Fewer than `count` keys means none remain after them.
   * Rejects with `KeysPageUnsupportedError` when the remote can't list keys;
   * other failures reject with their own error.
   */
  getKeysPage?(
    prefix: HexString,
    startKey: HexString,
    count: number
  ): Promise<HexString[]>;

  getChainSpecData(): Promise<ChainSpecData>;

  /** Disconnect from the source */
  destroy(): void;

  archive?: {
    getBody: (hash: HexString) => Promise<Uint8Array[]>;
    getHeader: (hash: HexString) => Promise<BlockHeader>;
    call: (
      hash: HexString,
      fnName: string,
      parameters: HexString
    ) => Promise<HexString>;
    getHashByHeight: (height: number) => Promise<HexString[]>;

    storageSubscription: SubstrateClient["archive"]["storageSubscription"];
  };
}

const METHOD_NOT_FOUND = -32601;
const RATE_LIMITED = new Set([-32004, -32999]);
const RATE_LIMIT_RETRIES = 10;
const FIRST_RETRY_AFTER_MS = 500;
const MAX_RETRY_AFTER_MS = 8_000;

const isRpcError = (error: unknown, code: number): error is RpcError =>
  error instanceof RpcError && error.code === code;

const requestedRetryAfterMs = (error: RpcError) => {
  const requested = (error.data as { retry_after_ms?: unknown } | undefined)
    ?.retry_after_ms;
  return typeof requested === "number" &&
    Number.isFinite(requested) &&
    requested >= 0
    ? requested
    : undefined;
};

const isRateLimited = (error: unknown): error is RpcError =>
  error instanceof RpcError && RATE_LIMITED.has(error.code);

export class KeysPageUnsupportedError extends Error {
  constructor(cause: unknown) {
    super("The source can't list storage keys by page", { cause });
    this.name = "KeysPageUnsupportedError";
  }
}

const STORAGE_READ_CONCURRENCY = 64;
const BULK_READ_SIZE = 200;
const BULK_READ_CONCURRENCY = 16;

type StorageChangeSet = { changes: [HexString, HexString | null][] };

export const wsSource = (
  url: string | string[],
  options: {
    atBlock?: number | string;
    logger?: Logger;
  } = {}
): Source => {
  const log = (options.logger ?? createLogger()).child({
    module: "remote-source",
  });

  const substrateClient = createClient(
    getWsProvider(url, {
      middleware,
      logger: (evt) => {
        switch (evt.type) {
          case SocketEvents.CONNECTING:
            return log.info({ url: evt.url }, evt.type);
          case SocketEvents.ERROR:
            return log.error({ error: evt.error }, evt.type);
          case SocketEvents.IN:
          case SocketEvents.OUT:
            return log.trace({ payload: evt.msg }, evt.type);
          default:
            return log.info(evt.type);
        }
      },
    })
  );
  const archive = substrateClient.archive;

  const request = async <T>(method: string, params: unknown[]): Promise<T> => {
    for (let retries = 0; ; retries++) {
      try {
        return await substrateClient.request<T>(method, params);
      } catch (error) {
        if (!isRateLimited(error) || retries >= RATE_LIMIT_RETRIES) throw error;
        const retryAfterMs = Math.min(
          requestedRetryAfterMs(error) ?? FIRST_RETRY_AFTER_MS * 2 ** retries,
          MAX_RETRY_AFTER_MS
        );
        log.debug({ method, retryAfterMs }, "rate limited, retrying");
        await new Promise((resolve) => setTimeout(resolve, retryAfterMs));
      }
    }
  };

  const hasArchiveStorage = async () =>
    (await request<{ methods: string[] }>("rpc_methods", [])).methods.includes(
      "archive_v1_storage"
    );

  const readValue = async (blockHash: HexString, key: HexString) => {
    const value = (await hasArchiveStorage())
      ? await archive.storage(blockHash, "value", key, null)
      : await request<HexString | null>("state_getStorage", [key, blockHash]);
    return value ? Binary.fromHex(value) : null;
  };

  const inBatchReadTurn = limitConcurrency(STORAGE_READ_CONCURRENCY);
  const readValuesInTurn = (blockHash: HexString, keys: HexString[]) => {
    let failure: unknown;
    return Promise.all(
      keys.map((key) =>
        inBatchReadTurn(async () => {
          if (failure) throw failure;
          try {
            return await readValue(blockHash, key);
          } catch (error) {
            failure ??= error;
            throw error;
          }
        })
      )
    );
  };

  const readValuesInBulk = async (blockHash: HexString, keys: HexString[]) => {
    const changeSets = await mapConcurrently(
      chunk(keys, BULK_READ_SIZE),
      BULK_READ_CONCURRENCY,
      (keys) =>
        request<StorageChangeSet[]>("state_queryStorageAt", [keys, blockHash])
    );
    const values = new Map(
      changeSets.flatMap((changeSet) =>
        (changeSet[0]?.changes ?? []).map(
          ([key, value]) => [key.toLowerCase(), value] as const
        )
      )
    );
    const omitted = [
      ...new Set(keys.filter((key) => !values.has(key.toLowerCase()))),
    ];
    const omittedValues = await readValuesInTurn(blockHash, omitted);
    const readOnTheirOwn = new Map(
      omitted.map((key, i) => [key, omittedValues[i]!])
    );
    return keys.map((key) => {
      const answered = key.toLowerCase();
      if (!values.has(answered)) return readOnTheirOwn.get(key)!;
      const value = values.get(answered);
      return value ? Binary.fromHex(value) : null;
    });
  };
  let readsInBulk = true;

  const block = new Promise<{
    blockHash: HexString;
    header: BlockHeader;
    body: Uint8Array[];
  }>(async (resolve, reject) => {
    try {
      // Resolve the block hash
      let blockHash: HexString;

      if (options.atBlock === undefined) {
        const finalizedHeight = await archive.finalizedHeight();
        const hashes = await archive.hashByHeight(finalizedHeight);
        const hash = hashes[0];
        if (!hash) {
          throw new Error(
            `No block found at finalized height ${finalizedHeight}`
          );
        }
        blockHash = hash;
      } else if (typeof options.atBlock === "number") {
        const hashes = await archive.hashByHeight(options.atBlock);
        const hash = hashes[0];
        if (!hash) {
          throw new Error(`No block found at height ${options.atBlock}`);
        }
        blockHash = hash;
      } else {
        blockHash = options.atBlock;
      }

      // Fetch and decode the header
      log.debug({ blockHash }, "loading block");
      const headerHex = await archive.header(blockHash);
      const header = blockHeader.dec(Binary.fromHex(headerHex));

      const body = await archive.body(blockHash);

      const block = { blockHash, header, body: body.map(Binary.fromHex) };
      log.debug({ hash: block.blockHash }, "block loaded");

      resolve(block);
    } catch (ex) {
      log.error(ex, "error loading block");
      reject(ex);
    }
  });

  return {
    block,

    async getStorage(key: HexString): Promise<Uint8Array | null> {
      const { blockHash } = await block;
      return readValue(blockHash, key);
    },

    async getStorageBatch(keys: HexString[]): Promise<(Uint8Array | null)[]> {
      const { blockHash } = await block;
      if (readsInBulk) {
        try {
          return await readValuesInBulk(blockHash, keys);
        } catch (error) {
          if (!isRpcError(error, METHOD_NOT_FOUND)) throw error;
          log.info("the remote can't read values in bulk, reading each key");
          readsInBulk = false;
        }
      }
      return readValuesInTurn(blockHash, keys);
    },

    async getStorageDescendants(
      prefix: HexString
    ): Promise<Record<HexString, Uint8Array>> {
      const { blockHash } = await block;
      const entries = await archive.storage(
        blockHash,
        "descendantsValues",
        prefix,
        null
      );
      const result: Record<HexString, Uint8Array> = {};
      for (const { key, value } of entries) {
        result[key] = Binary.fromHex(value);
      }
      return result;
    },

    async getKeysPage(prefix, startKey, count) {
      const { blockHash } = await block;
      try {
        return await request<HexString[]>("state_getKeysPaged", [
          prefix,
          count,
          startKey,
          blockHash,
        ]);
      } catch (error) {
        throw isRpcError(error, METHOD_NOT_FOUND)
          ? new KeysPageUnsupportedError(error)
          : error;
      }
    },

    getChainSpecData() {
      return substrateClient.getChainSpecData();
    },

    destroy(): void {
      substrateClient.destroy();
    },

    archive: {
      getBody: async (hash) => (await archive.body(hash)).map(Binary.fromHex),
      getHeader: async (hash) =>
        blockHeader.dec(Binary.fromHex(await archive.header(hash))),
      call: (hash, fnName, parameters) =>
        archive.call(hash, fnName, parameters),
      getHashByHeight: (height) => archive.hashByHeight(height),
      storageSubscription: archive.storageSubscription,
    },
  };
};

export const forkliftSource = (
  forklift: Forklift,
  options: {
    atBlock?: string;
  } = {}
): Source => {
  // @ts-expect-error
  const chain: Chain = forklift.__chain;
  // @ts-expect-error
  const source: Source = forklift.__source;

  const blockHash = Promise.resolve(
    options.atBlock ?? firstValueFrom(chain.finalized$)
  );

  const block = blockHash.then((hash) => {
    const block = chain.getBlock(hash);
    if (!block)
      throw new Error(
        `Block ${hash} not found. It must be the finalized or one of its descendants.`
      );

    return {
      blockHash: block.hash,
      header: block.header,
      body: block.body,
    };
  });

  return {
    block,
    getChainSpecData: () => source.getChainSpecData(),
    getStorage: async (key) => {
      const hash = await blockHash;
      const storageNode = await chain.getStorage(hash, key);
      return storageNode.value ?? null;
    },
    getStorageBatch: async (keys) => {
      const hash = await blockHash;
      const nodes = await chain.getStorageBatch(hash, keys);
      return nodes.map((v) => v.value ?? null);
    },
    getStorageDescendants: async (prefix) => {
      const hash = await blockHash;
      const nodes = await chain.getStorageDescendants(hash, prefix);
      return mapObject(nodes, (v) => v.value!);
    },
    getKeysPage: async (prefix, startKey, count) => {
      const hash = await blockHash;
      const keys: HexString[] = [];
      let key: HexString | null = startKey;
      while (keys.length < count) {
        key = await chain.getNextKey(hash, prefix, key);
        if (!key) break;
        keys.push(key);
      }
      return keys;
    },
    destroy() {},
  };
};
