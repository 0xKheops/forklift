import { Blake2256 } from "@polkadot-api/substrate-bindings";
import { Binary, type HexString } from "polkadot-api";
import {
  defer,
  filter,
  firstValueFrom,
  map,
  merge,
  mergeAll,
  share,
  startWith,
  switchMap,
  take,
  takeWhile,
  tap,
  type Observable,
} from "rxjs";
import { finalizedAndPruned$ } from "../../chain";
import type { ServerContext } from "../rpc_utils";
import { legacyMethod, RpcError } from "./method";

type ExtrinsicUpdate =
  | "ready"
  | "invalid"
  | { inBlock: HexString }
  | { retracted: HexString }
  | { finalized: HexString };

const enumPath = (value: unknown): string[] =>
  value && typeof value === "object" && "type" in value
    ? [String(value.type), ...enumPath((value as { value?: unknown }).value)]
    : [];

const acceptExtrinsic = async (
  extrinsic: HexString | undefined,
  { chain, txPool }: ServerContext
) => {
  if (typeof extrinsic !== "string" || !/^0x([0-9a-fA-F]{2})+$/.test(extrinsic))
    throw new RpcError(-32602, "Invalid extrinsic");
  const tx = Binary.fromHex(extrinsic);
  const best = chain.getBlock(await firstValueFrom(chain.best$))!;
  const validity = await txPool.validateTx(best, tx);
  if (!validity.success) {
    const [kind, ...reason] = enumPath(validity.value);
    throw kind === "Unknown"
      ? new RpcError(1011, "Unknown Transaction Validity", reason.join("."))
      : new RpcError(1010, "Invalid Transaction", reason.join("."));
  }
  return tx;
};

export const author_submitExtrinsic = legacyMethod<[HexString]>(
  async ([extrinsic], ctx) => {
    const tx = await acceptExtrinsic(extrinsic, ctx);
    await ctx.txPool.addTx(tx);
    return Binary.toHex(Blake2256(tx));
  }
);

export const extrinsicUpdates$ = async (
  [extrinsic]: [HexString],
  ctx: ServerContext
): Promise<Observable<ExtrinsicUpdate>> => {
  const tx = await acceptExtrinsic(extrinsic, ctx);
  const { chain, txPool } = ctx;
  const txHex = Binary.toHex(tx);
  const includedIn = new Set<HexString>();

  const inBlock$ = chain.newBlocks$.pipe(
    filter((hash) =>
      chain.getBlock(hash)!.body.some((ext) => Binary.toHex(ext) === txHex)
    ),
    tap((hash) => includedIn.add(hash)),
    map((inBlock) => ({ inBlock }))
  );
  const settled$ = finalizedAndPruned$(chain).pipe(
    map(({ finalized, pruned }) => [
      ...pruned
        .filter((hash) => includedIn.delete(hash))
        .map((retracted) => ({ retracted })),
      ...finalized
        .filter((hash) => includedIn.has(hash))
        .map((hash) => ({ finalized: hash })),
    ]),
    share()
  );
  const invalid$ = txPool.txEvicted$.pipe(
    filter((evicted) => Binary.toHex(evicted) === txHex),
    take(1),
    switchMap(() => settled$.pipe(startWith(null))),
    filter(() => includedIn.size === 0),
    map(() => "invalid" as const)
  );
  const ready$ = defer(() => txPool.addTx(tx).then(() => "ready" as const));

  return merge(inBlock$, settled$.pipe(mergeAll()), invalid$, ready$).pipe(
    takeWhile(
      (update) =>
        update !== "invalid" &&
        !(typeof update === "object" && "finalized" in update),
      true
    )
  );
};
