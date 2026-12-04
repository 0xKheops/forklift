import {
  getDynamicBuilder,
  getLookupFn,
} from "@polkadot-api/metadata-builders";
import {
  decAnyMetadata,
  unifyMetadata,
  type UnifiedMetadata,
} from "@polkadot-api/substrate-bindings";
import { describe, expect, test } from "bun:test";
import { Binary, type HexString } from "polkadot-api";
import { subMapPrefixes } from "./storage-layout";

const metadataOf = async (chain: "relay" | "parachain") =>
  unifyMetadata(
    decAnyMetadata(
      new Uint8Array(
        await Bun.file(
          new URL(`../.papi/metadata/${chain}.scale`, import.meta.url)
        ).arrayBuffer()
      )
    )
  );
const relayMetadata = () => metadataOf("relay");

const layoutOf = (metadata: UnifiedMetadata) => {
  const lookup = getLookupFn(metadata);
  const builder = getDynamicBuilder(lookup);
  return {
    subMapPrefixOf: subMapPrefixes(lookup),
    storageKey: (pallet: string, item: string, ...args: unknown[]) =>
      builder.buildStorage(pallet, item).keys.enc(...args) as HexString,
  };
};

const alice = "15oF4uVJwmo4TdGW7VfQxNLavjCXviqxT9S1MgbjMNHr6Sp5";

describe("subMapPrefixes", () => {
  test("drops the last key part of a map with two key parts", async () => {
    const { subMapPrefixOf, storageKey } = layoutOf(await relayMetadata());

    expect(subMapPrefixOf(storageKey("Staking", "ErasStakers", 7, alice))).toBe(
      storageKey("Staking", "ErasStakers", 7)
    );
  });

  test("drops only the last key part of a map with three key parts", async () => {
    const { subMapPrefixOf, storageKey } = layoutOf(await relayMetadata());

    expect(
      subMapPrefixOf(storageKey("Staking", "ErasStakersPaged", 7, alice, 3))
    ).toBe(storageKey("Staking", "ErasStakersPaged", 7, alice));
  });

  test.each([
    ["Blake2128Concat", "Identity"],
    ["Identity", "Blake2128Concat"],
    ["Blake2128", "Twox64Concat"],
    ["Blake2256", "Twox128"],
    ["Twox128", "Blake2256"],
    ["Twox256", "Identity"],
  ])("drops the last key part hashed with %s then %s", async (...tags) => {
    const metadata = await relayMetadata();
    const erasStakers = metadata.pallets
      .find(({ name }) => name === "Staking")!
      .storage!.items.find(({ name }) => name === "ErasStakers")!;
    if (erasStakers.type.tag !== "map") throw new Error("not a map");
    erasStakers.type.value.hashers = tags.map(
      (tag) => ({ tag, value: undefined }) as never
    );
    const { subMapPrefixOf, storageKey } = layoutOf(metadata);

    expect(subMapPrefixOf(storageKey("Staking", "ErasStakers", 7, alice))).toBe(
      storageKey("Staking", "ErasStakers", 7)
    );
  });

  test.each([
    [
      "relay",
      "MessageQueue",
      "Pages",
      [{ type: "Ump", value: { type: "Para", value: 1000 } }, 3],
    ],
    [
      "relay",
      "XcmPallet",
      "SupportedVersion",
      [0, { type: "V5", value: { parents: 1, interior: { type: "Here" } } }],
    ],
    [
      "relay",
      "Offences",
      "ConcurrentReportsIndex",
      [`0x${"01".repeat(16)}`, Binary.toHex(Binary.fromText("offence"))],
    ],
    [
      "parachain",
      "ForeignAssets",
      "Account",
      [{ parents: 1, interior: { type: "Here" } }, alice],
    ],
    [
      "parachain",
      "Uniques",
      "Attribute",
      [7, 3, Binary.toHex(Binary.fromText("colour"))],
    ],
  ] as const)(
    "drops the last variable length key part of %s %s.%s",
    async (chain, pallet, item, args) => {
      const { subMapPrefixOf, storageKey } = layoutOf(await metadataOf(chain));

      expect(subMapPrefixOf(storageKey(pallet, item, ...args))).toBe(
        storageKey(pallet, item, ...args.slice(0, -1))
      );
    }
  );

  test("measures a string key part by the bytes it takes", async () => {
    const metadata = await relayMetadata();
    const strType = metadata.lookup.find(
      ({ def }) => def.tag === "primitive" && def.value.tag === "str"
    )!;
    const erasStakers = metadata.pallets
      .find(({ name }) => name === "Staking")!
      .storage!.items.find(({ name }) => name === "ErasStakers")!;
    if (erasStakers.type.tag !== "map") throw new Error("not a map");
    const keyType = metadata.lookup[erasStakers.type.value.key]!;
    if (keyType.def.tag !== "tuple") throw new Error("not a tuple");
    keyType.def.value[0] = strType.id;
    erasStakers.type.value.hashers = [
      { tag: "Blake2128Concat" },
      { tag: "Blake2128Concat" },
    ] as never;
    const { subMapPrefixOf, storageKey } = layoutOf(metadata);
    const name = "\uFEFFera";

    expect(
      subMapPrefixOf(storageKey("Staking", "ErasStakers", name, alice))
    ).toBe(storageKey("Staking", "ErasStakers", name));
  });

  test("has no sub-map for keys of single key maps and plain values", async () => {
    const { subMapPrefixOf, storageKey } = layoutOf(await relayMetadata());

    expect(subMapPrefixOf(storageKey("System", "Account", alice))).toBeNull();
    expect(subMapPrefixOf(storageKey("Staking", "CurrentEra"))).toBeNull();
  });

  test("has no sub-map for keys that don't fit the map's key layout", async () => {
    const { subMapPrefixOf, storageKey } = layoutOf(await relayMetadata());
    const key = storageKey("Staking", "ErasStakers", 7, alice);

    expect(subMapPrefixOf(`${key}00`)).toBeNull();
    expect(subMapPrefixOf(key.slice(0, -2) as HexString)).toBeNull();
    expect(subMapPrefixOf(storageKey("Staking", "ErasStakers", 7))).toBeNull();
  });
});
