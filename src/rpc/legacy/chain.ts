import { Binary, type HexString } from "polkadot-api";
import {
  combineLatest,
  firstValueFrom,
  map,
  merge,
  mergeMap,
  take,
} from "rxjs";
import { finalizedAndPruned$, type Chain } from "../../chain";
import type { ServerContext } from "../rpc_utils";
import { readBlock, toJsonHeader } from "./block";
import { legacyMethod } from "./method";

export const chain_getBlockHash = legacyMethod<[number | null]>(
  async ([height], { chain, source }) => {
    const [best, blocks] = await firstValueFrom(
      combineLatest([chain.best$, chain.blocks$])
    );
    if (height == null) return best;

    let block = blocks[best];
    while (block && block.header.number > height) block = blocks[block.parent];
    if (block) return block.header.number === height ? block.hash : null;

    return (await source.archive?.getHashByHeight(height))?.[0] ?? null;
  }
);

export const chain_getHeader = legacyMethod<[HexString | null]>(
  async ([hash], ctx) =>
    toJsonHeader(await (await readBlock(ctx, hash)).header())
);

export const chain_getBlock = legacyMethod<[HexString | null]>(
  async ([hash], ctx) => {
    const block = await readBlock(ctx, hash);
    const [header, body] = await Promise.all([block.header(), block.body()]);
    return {
      block: {
        header: toJsonHeader(header),
        extrinsics: body.map(Binary.toHex),
      },
      justifications: null,
    };
  }
);

export const chain_getFinalizedHead = legacyMethod(async (_, { chain }) =>
  firstValueFrom(chain.finalized$)
);

const jsonHeaderOf = (chain: Chain) =>
  map((hash: HexString) => toJsonHeader(chain.getBlock(hash)!.header));

export const allHeads$ = (_: [], { chain }: ServerContext) =>
  chain.newBlocks$.pipe(jsonHeaderOf(chain));

export const newHeads$ = (_: [], { chain }: ServerContext) =>
  chain.best$.pipe(jsonHeaderOf(chain));

export const finalizedHeads$ = (_: [], { chain }: ServerContext) =>
  merge(
    chain.finalized$.pipe(take(1)),
    finalizedAndPruned$(chain).pipe(mergeMap(({ finalized }) => finalized))
  ).pipe(jsonHeaderOf(chain));
