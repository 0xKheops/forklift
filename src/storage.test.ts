import { describe, expect, test } from "bun:test";
import { Binary } from "polkadot-api";
import {
  createRoot,
  deleteValue,
  forEachDescendant,
  getDescendantNodes,
  getNextKeyWithValue,
  getNode,
  insertValue,
  type StorageNode,
} from "./storage";

const insert = (root: StorageNode, key: string, value: string) => {
  const bin = Binary.fromHex(key);
  return insertValue(root, bin, bin.length * 2, Binary.fromText(value));
};
const remove = (root: StorageNode, key: string) => {
  const bin = Binary.fromHex(key);
  return deleteValue(root, bin, bin.length * 2);
};
const insertMarker = (root: StorageNode, key: string) => {
  const bin = Binary.fromHex(key);
  return insertValue(root, bin, bin.length * 2, null);
};
const valueAt = (root: StorageNode, key: string) => {
  const bin = Binary.fromHex(key);
  return getNode(root, bin, bin.length * 2)?.value;
};
const markExhaustive = (root: StorageNode, prefix: string) => {
  const bin = Binary.fromHex(prefix);
  const node = getNode(root, bin, bin.length * 2)!;
  node.exhaustive = true;
  forEachDescendant(node, (descendant) => (descendant.exhaustive = true));
};
const keysWithValue = (root: StorageNode) =>
  getDescendantNodes(root, new Uint8Array(), 0).map(({ key }) =>
    Binary.toHex(key)
  );

describe("deleteValue", () => {
  test("marks a loaded key as deleted", () => {
    const root = insert(insert(createRoot(), "0x1234", "a"), "0x1256", "b");

    const deleted = remove(root, "0x1234");

    expect(valueAt(deleted, "0x1234")).toBeNull();
    expect(valueAt(deleted, "0x1256")).toEqual(Binary.fromText("b"));
    expect(keysWithValue(deleted)).toEqual(["0x1256"]);
  });

  test("leaves a deleted marker for a key that was never loaded", () => {
    const root = insert(createRoot(), "0x1234", "a");

    const deleted = remove(root, "0xabcd");

    expect(valueAt(root, "0xabcd")).toBeUndefined();
    expect(valueAt(deleted, "0xabcd")).toBeNull();
  });

  test("keeps the descendants of the deleted key", () => {
    const root = insert(insert(createRoot(), "0x12", "parent"), "0x1234", "a");

    const deleted = remove(root, "0x12");

    expect(valueAt(deleted, "0x12")).toBeNull();
    expect(valueAt(deleted, "0x1234")).toEqual(Binary.fromText("a"));
  });

  test("hashes like the same state built by inserts", () => {
    const deletedLast = remove(
      insert(insert(createRoot(), "0x1234", "a"), "0x1256", "b"),
      "0x1234"
    );
    const builtByInserts = insertMarker(
      insert(createRoot(), "0x1256", "b"),
      "0x1234"
    );

    expect(deletedLast.hash).toEqual(builtByInserts.hash);
    expect(remove(deletedLast, "0x1234").hash).toEqual(builtByInserts.hash);
  });

  test("keeps prefixes above the deleted key exhaustive", () => {
    const root = insert(insert(createRoot(), "0x1234", "a"), "0x1256", "b");
    markExhaustive(root, "0x12");

    const deleted = remove(remove(root, "0x1234"), "0x1299");
    const prefix = Binary.fromHex("0x12");

    expect(getNode(deleted, prefix, prefix.length * 2)?.exhaustive).toBe(true);
  });
});

describe("getNextKeyWithValue", () => {
  const nextKey = (root: StorageNode, after: string) => {
    const next = getNextKeyWithValue(root, Binary.fromHex(after));
    return next && Binary.toHex(next);
  };
  const root = remove(
    ["0x12", "0x1234", "0x1256", "0x20", "0x2001"].reduce(
      (root, key) => insert(root, key, "value"),
      createRoot()
    ),
    "0x1256"
  );

  test("walks the keys with a value in order", () => {
    const walked: string[] = [];
    for (let key = nextKey(root, "0x"); key; key = nextKey(root, key))
      walked.push(key);

    expect(walked).toEqual(["0x12", "0x1234", "0x20", "0x2001"]);
  });

  test("starts after keys that aren't stored", () => {
    expect(nextKey(root, "0x1240")).toBe("0x20");
    expect(nextKey(root, "0x2001")).toBeNull();
  });
});
