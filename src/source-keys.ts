import type { HexString } from "polkadot-api";
import type { Source } from "./source";

export const KEYS_PAGE_SIZE = 1000;

interface KeysPage {
  after: HexString;
  keys: HexString[];
  reachesEnd: boolean;
}

export interface SourceKeys {
  nextKey(prefix: HexString, after: HexString): Promise<HexString | null>;
  keysUnder(prefix: HexString, maxKeys: number): Promise<HexString[] | null>;
}

const firstIndexAfter = (sortedKeys: HexString[], key: HexString) => {
  let low = 0;
  let high = sortedKeys.length;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (sortedKeys[middle]! > key) high = middle;
    else low = middle + 1;
  }
  return low;
};

export const createSourceKeys = (
  getKeysPage: NonNullable<Source["getKeysPage"]>
): SourceKeys => {
  const pagesByPrefix = new Map<HexString, KeysPage[]>();
  const pendingPages = new Map<string, Promise<KeysPage>>();

  const covers = (page: KeysPage, key: HexString) =>
    page.after <= key && (page.reachesEnd || key < page.keys.at(-1)!);

  const fetchPage = (prefix: HexString, after: HexString) => {
    const pageId = `${prefix}:${after}`;
    const pending = pendingPages.get(pageId);
    if (pending) return pending;

    const page = getKeysPage(prefix, after, KEYS_PAGE_SIZE)
      .then((keys): KeysPage => {
        const page = {
          after,
          keys,
          reachesEnd: keys.length < KEYS_PAGE_SIZE,
        };
        pagesByPrefix.set(prefix, [...(pagesByPrefix.get(prefix) ?? []), page]);
        return page;
      })
      .finally(() => pendingPages.delete(pageId));
    pendingPages.set(pageId, page);
    return page;
  };

  const lastUsedPages = new Map<HexString, KeysPage>();
  const findPage = (prefix: HexString, key: HexString) => {
    const lastUsed = lastUsedPages.get(prefix);
    if (lastUsed && covers(lastUsed, key)) return lastUsed;
    return pagesByPrefix.get(prefix)?.find((page) => covers(page, key));
  };

  const pageAfter = async (prefix: HexString, after: HexString) =>
    findPage(prefix, after) ?? (await fetchPage(prefix, after));

  return {
    async nextKey(prefix, after) {
      const page = await pageAfter(prefix, after);
      lastUsedPages.set(prefix, page);
      return page.keys[firstIndexAfter(page.keys, after)] ?? null;
    },

    async keysUnder(prefix, maxKeys) {
      const keys: HexString[] = [];
      for (let after = prefix; ;) {
        const page = await pageAfter(prefix, after);
        keys.push(...page.keys.slice(firstIndexAfter(page.keys, after)));
        if (page.reachesEnd) return keys;
        if (keys.length >= maxKeys) return null;
        after = page.keys.at(-1)!;
      }
    },
  };
};
