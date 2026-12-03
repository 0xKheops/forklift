import { Binary, type HexString } from "polkadot-api";
import { combineLatest, firstValueFrom, map, merge, take } from "rxjs";
import type { Chain } from "../../chain";
import type { ServerContext } from "../rpc_utils";
import { nullIfUnknownBlock, readBlock, toJsonHeader } from "./block";
import { legacyMethod } from "./method";

type BlockNumber = number | HexString;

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
    ? Promise.all(height.map((item) => hashAt(Number(item))))
    : hashAt(Number(height));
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
