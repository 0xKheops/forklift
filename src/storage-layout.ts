import {
  getLookupCodecBuilder,
  type MetadataLookup,
} from "@polkadot-api/metadata-builders";
import {
  createDecoder,
  Twox128,
  type Codec,
  type Decoder,
} from "@polkadot-api/substrate-bindings";
import { mergeUint8 } from "polkadot-api/utils";
import { Binary, type HexString } from "polkadot-api";

export type SubMapPrefixOf = (key: HexString) => HexString | null;

type KeyPart =
  | { hash: "opaque"; bytes: number }
  | { hash: "concat"; bytes: number; keyLength: Decoder<number> };

const OPAQUE_HASH_BYTES: Record<string, number> = {
  Blake2128: 16,
  Blake2256: 32,
  Twox128: 16,
  Twox256: 32,
};
const CONCAT_HASH_BYTES: Record<string, number> = {
  Blake2128Concat: 16,
  Twox64Concat: 8,
  Identity: 0,
};
const ITEM_PREFIX_BYTES = 32;

type BytesWithReadPosition = Uint8Array & { i: number };

const decodedLength = (codec: Codec<unknown>): Decoder<number> =>
  createDecoder((bytes) => {
    codec.dec(bytes);
    return (bytes as BytesWithReadPosition).i;
  });

const keyPartLength = (part: KeyPart, rest: Uint8Array) =>
  part.hash === "opaque"
    ? part.bytes
    : part.bytes + part.keyLength(rest.slice(part.bytes));

const mapKeyParts = (
  lookup: MetadataLookup,
  buildCodec: (id: number) => Codec<unknown>,
  hashers: Array<{ tag: string }>,
  keyTypeId: number
): KeyPart[] | null => {
  const keyType = lookup(keyTypeId);
  const typeIds =
    keyType.type === "tuple"
      ? keyType.value.map(({ id }) => id)
      : keyType.type === "array"
        ? hashers.map(() => keyType.value.id)
        : [];
  if (typeIds.length !== hashers.length) return null;

  const parts = hashers.map(({ tag }, i): KeyPart | null => {
    if (tag in OPAQUE_HASH_BYTES)
      return { hash: "opaque", bytes: OPAQUE_HASH_BYTES[tag]! };
    if (tag in CONCAT_HASH_BYTES)
      return {
        hash: "concat",
        bytes: CONCAT_HASH_BYTES[tag]!,
        keyLength: decodedLength(buildCodec(typeIds[i]!)),
      };
    return null;
  });
  return parts.every((part) => part !== null) ? parts : null;
};

export const subMapPrefixes = (lookup: MetadataLookup): SubMapPrefixOf => {
  const buildCodec = getLookupCodecBuilder(lookup);
  const keyPartsByItem = new Map<HexString, KeyPart[]>();
  for (const pallet of lookup.metadata.pallets) {
    if (!pallet.storage) continue;
    const palletHash = Twox128(Binary.fromText(pallet.storage.prefix));
    for (const item of pallet.storage.items) {
      if (item.type.tag !== "map" || item.type.value.hashers.length < 2)
        continue;
      const parts = mapKeyParts(
        lookup,
        buildCodec,
        item.type.value.hashers,
        item.type.value.key
      );
      if (!parts) continue;
      const itemPrefix = mergeUint8([
        palletHash,
        Twox128(Binary.fromText(item.name)),
      ]);
      keyPartsByItem.set(Binary.toHex(itemPrefix), parts);
    }
  }

  return (key) => {
    const parts = keyPartsByItem.get(
      key.slice(0, 2 + 2 * ITEM_PREFIX_BYTES).toLowerCase() as HexString
    );
    if (!parts) return null;
    const binKey = Binary.fromHex(key);
    let partStart = ITEM_PREFIX_BYTES;
    let lastPartStart = partStart;
    try {
      for (const part of parts) {
        lastPartStart = partStart;
        partStart += keyPartLength(part, binKey.subarray(partStart));
      }
    } catch {
      return null;
    }
    if (partStart !== binKey.length) return null;
    return Binary.toHex(binKey.subarray(0, lastPartStart));
  };
};
