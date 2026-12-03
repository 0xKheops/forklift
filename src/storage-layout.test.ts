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
import type { HexString } from "polkadot-api";
import { subMapPrefixes } from "./storage-layout";

const relayMetadata = async () =>
  unifyMetadata(
    decAnyMetadata(
      new Uint8Array(
        await Bun.file(
          new URL("../.papi/metadata/relay.scale", import.meta.url)
        ).arrayBuffer()
      )
    )
  );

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
