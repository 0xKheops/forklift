import { Binary } from "polkadot-api";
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

    const result = await (
      await readBlock(ctx, best.hash)
    ).call(
      "AccountNonceApi_account_nonce",
      Binary.toHex(codec.args.enc([address]))
    );
    return Number(codec.value.dec(result));
  }
);
