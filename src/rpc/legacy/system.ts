import { Binary } from "polkadot-api";
import { mergeUint8 } from "polkadot-api/utils";
import { firstValueFrom } from "rxjs";
import { getCallCodec } from "../../codecs";
import { readBlock } from "./block";
import { legacyMethod, RpcError } from "./method";

export const system_chain = legacyMethod(
  async (_, { source }) => (await source.getChainSpecData()).name
);

export const system_name = legacyMethod(async () => "forklift");

export const system_properties = legacyMethod(
  async (_, { source }) => (await source.getChainSpecData()).properties
);

export const system_health = legacyMethod(async () => ({
  peers: 0,
  isSyncing: false,
  shouldHavePeers: false,
}));

export const system_accountNextIndex = legacyMethod<[string]>(
  async ([address], ctx) => {
    if (!address) throw new RpcError(-32602, "Missing account");
    const best = ctx.chain.getBlock(await firstValueFrom(ctx.chain.best$))!;
    const codec = await getCallCodec(best, "AccountNonceApi", "account_nonce");
    if (!codec) throw new RpcError(-32601, "AccountNonceApi not available");

    const account = codec.args.enc([address]);
    let nonce = codec.value.dec(
      await (
        await readBlock(ctx, best.hash)
      ).call("AccountNonceApi_account_nonce", Binary.toHex(account))
    );
    const pooledTags = await ctx.txPool.getProvidedTags(best);
    const nonceTag = () =>
      Binary.toHex(mergeUint8([account, codec.value.enc(nonce)]));
    while (pooledTags.has(nonceTag())) nonce++;
    return Number(nonce);
  }
);
