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
}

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

  return {
    async nextKey(prefix, after) {
      const page =
        pagesByPrefix.get(prefix)?.find((page) => covers(page, after)) ??
        (await fetchPage(prefix, after));
      return page.keys.find((key) => key > after) ?? null;
    },
  };
};
