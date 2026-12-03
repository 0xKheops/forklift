import { Bytes } from "@polkadot-api/substrate-bindings";
import { Binary, type HexString } from "polkadot-api";
import {
  concatMap,
  distinctUntilChanged,
  filter,
  map,
  pairwise,
  startWith,
} from "rxjs";
import type { ServerContext } from "../rpc_utils";
import { decodeRuntimeNames, readBlock, toJsonRuntimeVersion } from "./block";
import { legacyMethod, RpcError } from "./method";

const CLIENT_ERROR = 4003;

const stateMethod = <P extends unknown[]>(
  handler: (params: Partial<P>, ctx: ServerContext) => Promise<unknown>
) => legacyMethod<P>(handler, CLIENT_ERROR);

type StorageChangeSet = {
  block: HexString;
  changes: Array<[HexString, HexString | null]>;
};

const storageKey = (key: unknown): HexString => {
  const digits =
    typeof key === "string" ? key.replace(/^0x/, "").toLowerCase() : null;
  if (digits === null || !/^[0-9a-f]*$/.test(digits))
    throw new RpcError(-32602, `Invalid storage key ${key}`);
  return `0x${digits.length % 2 ? "0" : ""}${digits}`;
};

const storageKeys = (keys: unknown): HexString[] => {
  if (!Array.isArray(keys))
    throw new RpcError(-32602, "Storage keys must be an array");
  return [...new Set(keys.map(storageKey))];
};

const readChangeSet = async (
  ctx: ServerContext,
  keys: HexString[],
  hash?: HexString | null
): Promise<StorageChangeSet> => {
  const block = await readBlock(ctx, hash);
  const values = await block.storage(keys);
  return {
    block: block.hash,
    changes: keys.map((key, i) => [key, values[i] ?? null]),
  };
};

export const state_getStorage = stateMethod<[HexString, HexString | null]>(
  async ([key, hash], ctx) =>
    (await (await readBlock(ctx, hash)).storage([storageKey(key)]))[0]
);

export const state_queryStorageAt = stateMethod<
  [HexString[], HexString | null]
>(async ([requested, hash], ctx) => {
  const keys = storageKeys(requested ?? []);
  return keys.length ? [await readChangeSet(ctx, keys, hash)] : [];
});

export const state_call = stateMethod<[string, HexString, HexString | null]>(
  async ([fnName, data, hash], ctx) => {
    if (!fnName) throw new RpcError(-32602, "Missing runtime method");
    return (await readBlock(ctx, hash)).call(fnName, data ?? "0x");
  }
);

export const state_getRuntimeVersion = stateMethod<[HexString | null]>(
  async ([hash], ctx) =>
    toJsonRuntimeVersion(await (await readBlock(ctx, hash)).runtimeVersion())
);

export const state_getMetadata = stateMethod<[HexString | null]>(
  async ([hash], ctx) => {
    const opaque = await (
      await readBlock(ctx, hash)
    ).call("Metadata_metadata", "0x");
    return Binary.toHex(Bytes().dec(opaque));
  }
);

const changedEntries = (
  previous: StorageChangeSet | null,
  current: StorageChangeSet
): StorageChangeSet => ({
  block: current.block,
  changes: current.changes.filter(
    ([, value], i) => previous?.changes[i]?.[1] !== value
  ),
});

export const storage$ = ([requested]: [HexString[]], ctx: ServerContext) => {
  const keys = storageKeys(requested ?? []);
  if (!keys.length)
    throw new RpcError(-32602, "state_subscribeStorage requires storage keys");

  const log = ctx.chain.logger.child({ module: "legacy-rpc" });
  return ctx.chain.best$.pipe(
    concatMap((hash) =>
      readChangeSet(ctx, keys, hash).catch((error) => {
        log.error({ hash, error }, "state_subscribeStorage read failed");
        return null;
      })
    ),
    filter((changeSet) => changeSet !== null),
    startWith(null),
    pairwise(),
    map(([previous, current]) => changedEntries(previous, current!)),
    filter(({ changes }, i) => i === 0 || changes.length > 0)
  );
};

export const runtimeVersion$ = (_: [], { chain }: ServerContext) =>
  chain.best$.pipe(
    map((hash) =>
      toJsonRuntimeVersion(decodeRuntimeNames(chain.getBlock(hash)!.runtime))
    ),
    distinctUntilChanged(
      (previous, current) =>
        JSON.stringify(previous) === JSON.stringify(current)
    )
  );
