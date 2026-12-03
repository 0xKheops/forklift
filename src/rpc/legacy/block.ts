import {
  blockHeader,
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
  type StorageItemResponse,
} from "@polkadot-api/substrate-client";
import { Binary, type BlockHeader, type HexString } from "polkadot-api";
import { firstValueFrom } from "rxjs";
import type { Block } from "../../block-builder/create-block";
import { blockStorage } from "../../executor/chainToStorage";
import type { RuntimeVersion } from "../../executor/interface";
import type { Source } from "../../source";
import type { ServerContext } from "../rpc_utils";
import { RpcError } from "./method";

export interface BlockReader {
  hash: HexString;
  header: () => Promise<BlockHeader>;
  body: () => Promise<Uint8Array[]>;
  storage: (keys: HexString[]) => Promise<Array<HexString | null>>;
  call: (fnName: string, params: HexString) => Promise<HexString>;
  runtimeVersion: () => Promise<RuntimeVersion>;
}

export const readBlock = async (
  ctx: ServerContext,
  hash?: HexString | null
): Promise<BlockReader> => {
  const target = hash ?? (await firstValueFrom(ctx.chain.best$));
  const block = ctx.chain.getBlock(target);
  if (block) return forkedBlockReader(ctx, block);
  if (ctx.source.archive) return remoteBlockReader(ctx.source.archive, target);
  throw new UnknownBlockError(target);
};

class UnknownBlockError extends RpcError {
  constructor(hash: HexString) {
    super(-32602, `Unknown block ${hash}`);
  }
}

export const nullIfUnknownBlock = <T>(read: Promise<T>): Promise<T | null> =>
  read.catch((error) => {
    if (
      error instanceof UnknownBlockError ||
      error instanceof BlockHashNotFoundError
    )
      return null;
    throw error;
  });

const forkedBlockReader = (
  { chain, getOptions }: ServerContext,
  block: Block
): BlockReader => ({
  hash: block.hash,
  header: async () => block.header,
  body: async () => block.body,
  storage: async (keys) =>
    (await chain.getStorageBatch(block.hash, keys)).map((node) =>
      node.value ? Binary.toHex(node.value) : null
    ),
  call: async (fnName, params) =>
    (
      await chain.executor.runRuntimeCall({
        storage: blockStorage(chain, block.hash),
        call: fnName,
        params,
        mockSignatureHost: getOptions().mockSignatureHost ? 1 : 0,
      })
    ).result,
  runtimeVersion: async () => decodeRuntimeNames(block.runtime),
});

const hexText = (value: string) => Binary.toText(Binary.fromHex(value));

export const decodeRuntimeNames = (
  runtime: RuntimeVersion
): RuntimeVersion => ({
  ...runtime,
  specName: hexText(runtime.specName),
  implName: hexText(runtime.implName),
});

const CORE_API_ID: HexString = "0xdf6acb689907609b";
const coreVersionFields = {
  specName: str,
  implName: str,
  authoringVersion: u32,
  specVersion: u32,
  implVersion: u32,
  apis: Vector(Tuple(Hex(8), u32)),
};
const coreVersionV2 = Struct(coreVersionFields);
const coreVersionV3 = Struct({ ...coreVersionFields, transactionVersion: u32 });
const coreVersionV4 = Struct({
  ...coreVersionFields,
  transactionVersion: u32,
  stateVersion: u8,
});

const decodeCoreVersion = (encoded: HexString): RuntimeVersion => {
  const { apis } = coreVersionV2.dec(encoded);
  const core = apis.find(([id]) => id === CORE_API_ID)?.[1] ?? 0;
  const codec =
    core >= 4 ? coreVersionV4 : core === 3 ? coreVersionV3 : coreVersionV2;
  return { transactionVersion: 1, stateVersion: 0, ...codec.dec(encoded) };
};

const remoteBlockReader = (
  archive: NonNullable<Source["archive"]>,
  hash: HexString
): BlockReader => ({
  hash,
  header: () => archive.getHeader(hash),
  body: () => archive.getBody(hash),
  storage: (keys) =>
    new Promise((resolve, reject) => {
      const values = new Map<HexString, HexString>();
      archive.storageSubscription(
        hash,
        keys.map((key) => ({ key, type: "value" as const })),
        null,
        (item: StorageItemResponse) => {
          if (item.value) values.set(item.key, item.value);
        },
        reject,
        () => resolve(keys.map((key) => values.get(key) ?? null))
      );
    }),
  call: (fnName, params) => archive.call(hash, fnName, params),
  runtimeVersion: async () =>
    decodeCoreVersion(await archive.call(hash, "Core_version", "0x")),
});

const digestItem = blockHeader.inner.digests.inner;

export const toJsonHeader = (header: BlockHeader) => ({
  parentHash: header.parentHash,
  number: `0x${header.number.toString(16)}`,
  stateRoot: header.stateRoot,
  extrinsicsRoot: header.extrinsicRoot,
  digest: {
    logs: header.digests.map((item) => Binary.toHex(digestItem.enc(item))),
  },
});

export const toJsonRuntimeVersion = (runtime: RuntimeVersion) => ({
  ...runtime,
  systemVersion: runtime.stateVersion,
});
