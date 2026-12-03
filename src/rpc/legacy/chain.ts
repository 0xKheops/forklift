import { Binary, type HexString } from "polkadot-api";
import { combineLatest, firstValueFrom, map, merge, take } from "rxjs";
import type { Chain } from "../../chain";
import type { ServerContext } from "../rpc_utils";
import { nullIfUnknownBlock, readBlock, toJsonHeader } from "./block";
import { legacyMethod, RpcError } from "./method";

type BlockNumber = number | HexString;

const blockHeight = (value: unknown) => {
  const height =
    typeof value === "string" && /^(0x)?[0-9a-fA-F]+$/.test(value)
      ? parseInt(value, 16)
      : value;
  if (typeof height !== "number" || !Number.isSafeInteger(height) || height < 0)
    throw new RpcError(-32602, `Invalid block height ${value}`);
  return height;
};

export const chain_getBlockHash = legacyMethod<
  [BlockNumber | BlockNumber[] | null]
>(async ([height], { chain, source }) => {
  const [best, blocks] = await firstValueFrom(
    combineLatest([chain.best$, chain.blocks$])
  );
  if (height == null) return best;

  const hashAt = async (height: number) => {
    let block = blocks[best];
    while (block && block.header.number > height) block = blocks[block.parent];
    if (block) return block.header.number === height ? block.hash : null;

    return (await source.archive?.getHashByHeight(height))?.[0] ?? null;
  };
  return Array.isArray(height)
    ? Promise.all(height.map((item) => hashAt(blockHeight(item))))
    : hashAt(blockHeight(height));
});

export const chain_getHeader = legacyMethod<[HexString | null]>(
  async ([hash], ctx) => {
    const header = await nullIfUnknownBlock(
      readBlock(ctx, hash).then((block) => block.header())
    );
    return header && toJsonHeader(header);
  }
);

export const chain_getBlock = legacyMethod<[HexString | null]>(
  async ([hash], ctx) =>
    nullIfUnknownBlock(
      readBlock(ctx, hash).then(async (block) => {
        const [header, body] = await Promise.all([
          block.header(),
          block.body(),
        ]);
        return {
          block: {
            header: toJsonHeader(header),
            extrinsics: body.map(Binary.toHex),
          },
          justifications: null,
        };
      })
    )
);

export const chain_getFinalizedHead = legacyMethod(async (_, { chain }) =>
  firstValueFrom(chain.finalized$)
);

const jsonHeaderOf = (chain: Chain) =>
  map((hash: HexString) => toJsonHeader(chain.getBlock(hash)!.header));

export const allHeads$ = (_: [], { chain }: ServerContext) =>
  merge(chain.best$.pipe(take(1)), chain.newBlocks$).pipe(jsonHeaderOf(chain));

export const newHeads$ = (_: [], { chain }: ServerContext) =>
  chain.best$.pipe(jsonHeaderOf(chain));

export const finalizedHeads$ = (_: [], { chain }: ServerContext) =>
  chain.finalized$.pipe(jsonHeaderOf(chain));
