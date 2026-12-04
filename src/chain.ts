import type { Logger } from "pino";
import { Binary, type HexString } from "polkadot-api";
import {
  BehaviorSubject,
  filter,
  map,
  pairwise,
  Subject,
  withLatestFrom,
  type Observable,
} from "rxjs";
import {
  createBlock,
  type Block,
  type CreateBlockParams,
} from "./block-builder/create-block";
import { setBlockMeta } from "./codecs";
import type { Executor } from "./executor/interface";
import { chunk, limitConcurrency } from "./map-concurrently";
import { KeysPageUnsupportedError, type Source } from "./source";
import { createSourceKeys, KEYS_PAGE_SIZE } from "./source-keys";
import type { SubMapPrefixOf } from "./storage-layout";
import {
  createRoot,
  deleteValue,
  forEachDescendant,
  getDescendantNodes,
  getDiff,
  getNextKeyWithValue,
  getNode,
  getSoftDeletedDescendantKeys,
  insertValue,
  type StorageNode,
} from "./storage";

export interface Chain {
  blocks$: Observable<Record<HexString, Block>>;
  newBlocks$: Observable<HexString>;
  best$: Observable<HexString>;
  finalized$: Observable<HexString>;
  executor: Executor;
  logger: Logger;

  getBlock: (hash: HexString) => Block | undefined;

  newBlock: (params: CreateBlockParams) => Promise<Block>;
  changeFinalized: (hash: HexString) => void;
  setStorage: (
    hash: HexString,
    changes: Record<HexString, Uint8Array | null>
  ) => void;

  storageStats: { hits: number; misses: number };
  resetStats: () => void;
  getStorage: (hash: HexString, key: HexString) => Promise<StorageNode>;
  getStorageBatch: (
    hash: HexString,
    keys: HexString[]
  ) => Promise<StorageNode[]>;
  getStorageDescendants: (
    hash: HexString,
    prefix: HexString
  ) => Promise<Record<HexString, StorageNode>>;
  getNextKey: (
    hash: HexString,
    prefix: HexString,
    key: HexString
  ) => Promise<HexString | null>;

  // prev: undefined means unknown: the storage value wasn't loaded. So it was set, but we don't know the value we had previously
  // prev: null means the value was empty.
  getStorageDiff: (
    hash: HexString,
    baseHash?: HexString
  ) => Promise<
    Record<string, { value: Uint8Array | null; prev?: Uint8Array | null }>
  >;

  hrmpChannels: Set<number>;
  openHrmpChannel: (recipientParaId: number) => void;
}

const CODE_KEY: HexString = "0x3a636f6465"; // hex-encoded ":code"

export interface ChainOptions {
  subMapPrefixes?: (initialBlock: Block) => Promise<SubMapPrefixOf>;
}

export const createChain = (
  source: Source,
  executor: Executor,
  logger: Logger,
  options: ChainOptions = {}
): Chain => {
  const log = logger.child({ module: "chain" });
  const blocks$ = new BehaviorSubject<Record<HexString, Block>>({});
  const newBlocks$ = new Subject<HexString>();
  const bestSrc$ = new BehaviorSubject<HexString | null>(null);
  const best$ = bestSrc$.pipe(filter((v) => v != null));
  const finalizedSrc$ = new BehaviorSubject<HexString | null>(null);
  const finalized$ = finalizedSrc$.pipe(filter((v) => v != null));

  // Create the initial block from the source
  const asyncInitialBlock: Promise<Block> = source.block.then(async (block) => {
    log.debug("loading code");
    const code = await source.getStorage(CODE_KEY);

    if (!code) {
      throw new Error("No runtime code found at source block");
    }

    log.debug("code loaded, getting runtime");
    const initialRuntime = await executor.getRuntimeVersion(code);
    log.debug("runtime loaded");

    const result: Block = {
      hash: block.blockHash,
      parent:
        "0x0000000000000000000000000000000000000000000000000000000000000000",
      header: block.header,
      body: block.body,
      code,
      storageRoot: insertValue(
        createRoot(),
        Binary.fromHex(CODE_KEY),
        CODE_KEY.length - 2,
        code
      ),
      runtime: initialRuntime,
      children: [],
    };

    blocks$.next({
      [result.hash]: result,
    });
    setBlockMeta(chain, result);

    bestSrc$.next(result.hash);
    finalizedSrc$.next(result.hash);

    return result;
  });
  // Mark as a caught error
  asyncInitialBlock.catch((ex) => {
    log.error(ex);
  });

  const getBlock = (hash: HexString) => blocks$.getValue()[hash]!;
  const assertBlock = (hash: HexString) => {
    const block = getBlock(hash);
    if (!block) {
      throw new Error(`Block not found`);
    }
    return block;
  };

  const isDescendant = (parentHash: HexString, descendantHash: HexString) => {
    const parent = getBlock(parentHash);
    let block = getBlock(descendantHash);
    while (block.header.number > parent.header.number) {
      block = getBlock(block.parent);
    }
    return block.hash === parent.hash;
  };
  const assertFinalizedDescendant = (hash: HexString) => {
    if (!isDescendant(finalizedSrc$.getValue()!, hash)) {
      throw new Error(`Block is not a descendant of finalized`);
    }
  };

  const changeFinalized = (hash: HexString) => {
    assertBlock(hash);
    assertFinalizedDescendant(hash);

    if (!isDescendant(hash, bestSrc$.getValue()!)) {
      bestSrc$.next(hash);
    }
    finalizedSrc$.next(hash);
  };

  const storageStats = {
    hits: 0,
    misses: 0,
  };
  const resetStats = () => {
    storageStats.hits = 0;
    storageStats.misses = 0;
  };

  const setStorage = (
    hash: HexString,
    changes: Record<HexString, Uint8Array | null>
  ): void => {
    const block = assertBlock(hash);
    for (const key in changes) {
      const binKey = Binary.fromHex(key);
      if (changes[key]) {
        block.storageRoot = insertValue(
          block.storageRoot,
          binKey,
          binKey.length * 2,
          changes[key]
        );
      } else {
        block.storageRoot = deleteValue(
          block.storageRoot,
          binKey,
          binKey.length * 2
        );
      }
    }
  };

  const isLoaded = (root: StorageNode, binKey: Uint8Array) =>
    getNode(root, binKey, binKey.length * 2)?.value !== undefined;

  const loadedBlockNode = (
    block: Block,
    initialBlock: Block,
    binKey: Uint8Array
  ) => {
    const node =
      getNode(block.storageRoot, binKey, binKey.length * 2) ??
      // The initialBlock's storage might mutate as data is loaded from source
      // and because of the immutable storage structure, newer blocks won't see that state.
      getNode(initialBlock.storageRoot, binKey, binKey.length * 2);
    return node?.value !== undefined ? node : null;
  };

  const SOURCE_READS_PER_CALL = 64;
  const SOURCE_VALUES_PER_BULK_READ = 200;
  interface PendingSourceRead {
    stored: Promise<void>;
    inBulk: boolean;
  }
  const pendingSourceReads = new Map<HexString, PendingSourceRead>();
  const unreadKeys = (keys: HexString[]) =>
    [...new Set(keys)].filter((key) => !pendingSourceReads.has(key));
  const keysWithoutOwnRead = (keys: HexString[]) =>
    [...new Set(keys)].filter(
      (key) => pendingSourceReads.get(key)?.inBulk ?? true
    );
  const storeWhenRead = (
    initialBlock: Block,
    key: HexString,
    value: Promise<Uint8Array | null>,
    inBulk: boolean
  ) => {
    const binKey = Binary.fromHex(key);
    const stored = value.then((loaded) => {
      if (!isLoaded(initialBlock.storageRoot, binKey))
        initialBlock.storageRoot = insertValue(
          initialBlock.storageRoot,
          binKey,
          binKey.length * 2,
          loaded
        );
    });
    const bulkRead = pendingSourceReads.get(key);
    const pending: PendingSourceRead = {
      stored: bulkRead
        ? Promise.race([bulkRead.stored.catch(() => stored), stored])
        : stored,
      inBulk,
    };
    const forget = () => {
      if (pendingSourceReads.get(key) === pending)
        pendingSourceReads.delete(key);
    };
    pending.stored.then(forget, forget);
    pendingSourceReads.set(key, pending);
  };
  const sourceReadsOf = (keys: HexString[]) =>
    Promise.all(keys.map((key) => pendingSourceReads.get(key)?.stored));

  const readFromSource = (initialBlock: Block, keys: HexString[]) => {
    const unread = keysWithoutOwnRead(keys);
    const values = unread.map(() => Promise.withResolvers<Uint8Array | null>());
    let nextRead = 0;
    const readInTurn = async () => {
      while (nextRead < unread.length) {
        const i = nextRead++;
        await source
          .getStorage(unread[i]!)
          .then(values[i]!.resolve, values[i]!.reject);
      }
    };
    for (let i = 0; i < Math.min(SOURCE_READS_PER_CALL, unread.length); i++)
      readInTurn();

    unread.forEach((key, i) =>
      storeWhenRead(initialBlock, key, values[i]!.promise, false)
    );
    return sourceReadsOf(keys);
  };

  const singleReadsAfterFailedBulkRead = limitConcurrency(
    SOURCE_READS_PER_CALL
  );
  const readFromSourceInBulk = (initialBlock: Block, keys: HexString[]) => {
    for (const bulk of chunk(unreadKeys(keys), SOURCE_VALUES_PER_BULK_READ)) {
      const values = new Promise<(Uint8Array | null)[]>((resolve) =>
        resolve(source.getStorageBatch(bulk))
      );
      bulk.forEach((key, i) =>
        storeWhenRead(
          initialBlock,
          key,
          values.then(
            (values) => values[i]!,
            () => singleReadsAfterFailedBulkRead(() => source.getStorage(key))
          ),
          true
        )
      );
    }
    return sourceReadsOf(keys);
  };

  const STORAGE_ITEM_PREFIX_BYTES = 32;
  const storageItemPrefixOf = (key: HexString) => {
    const prefix = key.slice(0, 2 + 2 * STORAGE_ITEM_PREFIX_BYTES) as HexString;
    return prefix === key ? null : prefix;
  };

  let subMapPrefixOf: SubMapPrefixOf = () => null;
  if (options.subMapPrefixes)
    asyncInitialBlock.then(options.subMapPrefixes).then(
      (prefixes) => (subMapPrefixOf = prefixes),
      (error) => log.warn(error, "loading sub-maps whole is off")
    );

  const isUnderLoadedPrefix = (root: StorageNode, key: HexString) =>
    [storageItemPrefixOf(key), subMapPrefixOf(key)].some(
      (prefix) => prefix !== null && isExhaustive(root, prefix)
    );

  const loadPrefixFromOneKeyPage = async (
    initialBlock: Block,
    prefix: HexString
  ) => {
    if (!sourceKeys || isExhaustive(initialBlock.storageRoot, prefix)) return;
    try {
      await sourceKeys.nextKey(prefix, prefix);
    } catch (error) {
      if (!stopListingKeysIfUnsupported(error))
        log.debug(error, "listing the prefix keys failed");
    }
  };

  const loadSmallStorageItems = (initialBlock: Block, keys: HexString[]) => {
    const itemPrefixes = new Set(
      keys.map(storageItemPrefixOf).filter((prefix) => prefix !== null)
    );
    return Promise.all(
      [...itemPrefixes].map((prefix) =>
        loadPrefixFromOneKeyPage(initialBlock, prefix)
      )
    );
  };

  const SUB_MAP_MISSES_BEFORE_LOAD = 2;
  const SUB_MAP_MAX_KEYS = 10 * KEYS_PAGE_SIZE;
  const subMapMisses = new Map<HexString, number>();
  const subMapLoads = new Map<HexString, Promise<void>>();

  const subMapsToLoad = (keys: HexString[]) => {
    const prefixes = new Set<HexString>();
    for (const key of new Set(keys)) {
      const prefix = subMapPrefixOf(key);
      if (!prefix) continue;
      const misses =
        (subMapMisses.get(prefix) ?? 0) + (pendingSourceReads.has(key) ? 0 : 1);
      subMapMisses.set(prefix, misses);
      if (misses >= SUB_MAP_MISSES_BEFORE_LOAD) prefixes.add(prefix);
    }
    return [...prefixes];
  };

  const loadSubMap = (initialBlock: Block, prefix: HexString) => {
    const pending = subMapLoads.get(prefix);
    if (pending) return pending;
    const load = (async () => {
      if (!sourceKeys || isUnderLoadedPrefix(initialBlock.storageRoot, prefix))
        return;
      const keys = await sourceKeys.keysUnder(prefix, SUB_MAP_MAX_KEYS);
      if (keys) await loadWholePrefixValues(prefix, keys);
    })().catch((error) => {
      if (!stopListingKeysIfUnsupported(error))
        log.debug(error, "loading the sub-map failed");
    });
    subMapLoads.set(prefix, load);
    return load;
  };

  const loadFromSource = async (initialBlock: Block, keys: HexString[]) => {
    const unknownKeys = () =>
      keys.filter((key) => {
        const binKey = Binary.fromHex(key);
        if (isLoaded(initialBlock.storageRoot, binKey)) return false;
        if (!isUnderLoadedPrefix(initialBlock.storageRoot, key)) return true;
        initialBlock.storageRoot = insertValue(
          initialBlock.storageRoot,
          binKey,
          binKey.length * 2,
          null
        );
        return false;
      });

    const unknown = unknownKeys();
    if (!unknown.length) return;
    const subMaps = subMapsToLoad(unknown);
    const ownRead = readFromSource(initialBlock, unknown);
    const prefixLoads = loadSmallStorageItems(initialBlock, unknown)
      .then(() =>
        Promise.all(subMaps.map((prefix) => loadSubMap(initialBlock, prefix)))
      )
      .then(() => (unknownKeys().length ? ownRead : undefined));
    await Promise.race([ownRead, prefixLoads]);
  };

  const getStorage = async (
    hash: HexString,
    key: HexString
  ): Promise<StorageNode> => {
    const initialBlock = await asyncInitialBlock;

    const block = assertBlock(hash);
    const binKey = Binary.fromHex(key);
    const node = loadedBlockNode(block, initialBlock, binKey);
    if (node) {
      storageStats.hits++;
      return node;
    }
    storageStats.misses++;

    await loadFromSource(initialBlock, [key]);
    return (
      loadedBlockNode(block, initialBlock, binKey) ??
      getNode(initialBlock.storageRoot, binKey, binKey.length * 2)!
    );
  };

  const getStorageBatch = async (
    hash: HexString,
    keys: HexString[]
  ): Promise<StorageNode[]> => {
    const initialBlock = await asyncInitialBlock;
    const block = assertBlock(hash);

    const pending = keys
      .map((key) => ({ key, binKey: Binary.fromHex(key) }))
      .filter(({ binKey }) => !loadedBlockNode(block, initialBlock, binKey));

    if (pending.length) storageStats.misses++;
    else storageStats.hits++;

    await loadFromSource(
      initialBlock,
      pending.map(({ key }) => key)
    );

    return keys.map((key) => {
      const binKey = Binary.fromHex(key);
      return (
        loadedBlockNode(block, initialBlock, binKey) ??
        getNode(initialBlock.storageRoot, binKey, binKey.length * 2)!
      );
    });
  };

  const storeWholePrefix = (
    initialBlock: Block,
    prefix: HexString,
    entries: Array<[HexString, Uint8Array | null]>
  ): StorageNode => {
    for (const [key, value] of entries) {
      const binKey = Binary.fromHex(key);
      if (isLoaded(initialBlock.storageRoot, binKey)) continue;
      initialBlock.storageRoot = insertValue(
        initialBlock.storageRoot,
        binKey,
        binKey.length * 2,
        value
      );
    }
    return markWholePrefixLoaded(initialBlock, prefix);
  };

  const markWholePrefixLoaded = (
    initialBlock: Block,
    prefix: HexString
  ): StorageNode => {
    const binPrefix = Binary.fromHex(prefix);
    if (!getNode(initialBlock.storageRoot, binPrefix, binPrefix.length * 2))
      initialBlock.storageRoot = insertValue(
        initialBlock.storageRoot,
        binPrefix,
        binPrefix.length * 2,
        null
      );
    const rootNode = getNode(
      initialBlock.storageRoot,
      binPrefix,
      binPrefix.length * 2
    )!;
    rootNode.exhaustive = true;
    forEachDescendant(rootNode, (node) => (node.exhaustive = true));
    return rootNode;
  };

  const loadDescendantsFromSource = async (
    prefix: HexString
  ): Promise<StorageNode> => {
    const initialBlock = await asyncInitialBlock;
    const binPrefix = Binary.fromHex(prefix);

    const loadedNode = getNode(
      initialBlock.storageRoot,
      binPrefix,
      binPrefix.length * 2
    );
    if (loadedNode?.exhaustive) {
      storageStats.hits++;
      return loadedNode;
    }

    storageStats.misses++;
    await loadPrefixFromOneKeyPage(initialBlock, prefix);
    const listedNode = getNode(
      initialBlock.storageRoot,
      binPrefix,
      binPrefix.length * 2
    );
    if (listedNode?.exhaustive) return listedNode;

    const sourceDescendants = await source.getStorageDescendants(prefix);
    return storeWholePrefix(
      initialBlock,
      prefix,
      Object.entries(sourceDescendants) as Array<[HexString, Uint8Array]>
    );
  };

  const loadWholePrefixValues = async (
    prefix: HexString,
    keys: HexString[]
  ) => {
    const initialBlock = await asyncInitialBlock;
    const keysWithPrefix = keys[0] === prefix ? keys : [prefix, ...keys];
    const read = subMapLoads.has(prefix)
      ? readFromSourceInBulk
      : readFromSource;
    await read(
      initialBlock,
      keysWithPrefix.filter(
        (key) => !isLoaded(initialBlock.storageRoot, Binary.fromHex(key))
      )
    );
    markWholePrefixLoaded(initialBlock, prefix);
  };

  const getStorageDescendants = async (
    hash: HexString,
    prefix: HexString
  ): Promise<Record<HexString, StorageNode>> => {
    await asyncInitialBlock;
    const block = assertBlock(hash);
    const binPrefix = Binary.fromHex(prefix);

    const getNodeDescendants = (node: StorageNode | null) =>
      node
        ? Object.fromEntries(
            getDescendantNodes(node, binPrefix, binPrefix.length * 2).map(
              ({ key, node }) => [Binary.toHex(key), node]
            )
          )
        : {};

    const getBlockNode = () =>
      getNode(block.storageRoot, binPrefix, binPrefix.length * 2);
    const cachedNode = getBlockNode();
    if (cachedNode?.exhaustive) {
      storageStats.hits++;
      return getNodeDescendants(cachedNode);
    }

    const rootNode = await loadDescendantsFromSource(prefix);
    const blockNode = getBlockNode();

    // There's a temptation to propagate this exhaustive to the blockNode
    // but then it could mess up storage diffs.

    // Soft-deleted keys in blockNode must explicitly exclude entries from rootNode.
    // getDescendantNodes skips null-valued nodes, so without this the old rootNode
    // value would leak through for deleted keys.
    const deletedKeys = blockNode
      ? new Set(
          getSoftDeletedDescendantKeys(
            blockNode,
            binPrefix,
            binPrefix.length * 2
          ).map(Binary.toHex)
        )
      : null;

    const rootDescendants = getNodeDescendants(rootNode);
    return {
      ...(deletedKeys
        ? Object.fromEntries(
            Object.entries(rootDescendants).filter(
              ([key]) => !deletedKeys.has(key)
            )
          )
        : rootDescendants),
      ...getNodeDescendants(blockNode),
    };
  };

  const isExhaustive = (root: StorageNode, prefix: HexString) => {
    const binPrefix = Binary.fromHex(prefix);
    return !!getNode(root, binPrefix, binPrefix.length * 2)?.exhaustive;
  };

  const nextKeyWithValue = (
    root: StorageNode,
    prefix: HexString,
    after: HexString
  ): HexString | null => {
    const binPrefix = Binary.fromHex(prefix);
    const prefixNode = getNode(root, binPrefix, binPrefix.length * 2);
    if (!prefixNode || (after > prefix && !after.startsWith(prefix)))
      return null;
    if (after < prefix && prefixNode.value) return prefix;
    const next = getNextKeyWithValue(
      prefixNode,
      Binary.fromHex(after < prefix ? prefix : after),
      binPrefix,
      binPrefix.length * 2
    );
    return next && Binary.toHex(next);
  };

  const getKeysPage = source.getKeysPage?.bind(source);
  let sourceKeys =
    getKeysPage &&
    createSourceKeys(async (prefix, startKey, count) => {
      const keys = await getKeysPage(prefix, startKey, count);
      const holdsWholePrefix = startKey <= prefix && keys.length < count;
      if (holdsWholePrefix) await loadWholePrefixValues(prefix, keys);
      return keys;
    });

  const stopListingKeysIfUnsupported = (error: unknown) => {
    if (!(error instanceof KeysPageUnsupportedError)) return false;
    if (sourceKeys) log.warn(error, "loading whole prefixes instead");
    sourceKeys = undefined;
    return true;
  };

  const nextSourceKey = async (
    prefix: HexString,
    after: HexString
  ): Promise<HexString | null> => {
    const initialBlock = await asyncInitialBlock;
    if (sourceKeys && !isExhaustive(initialBlock.storageRoot, prefix)) {
      try {
        return await sourceKeys.nextKey(prefix, after);
      } catch (error) {
        if (!stopListingKeysIfUnsupported(error)) throw error;
      }
    }

    await loadDescendantsFromSource(prefix);
    return nextKeyWithValue(initialBlock.storageRoot, prefix, after);
  };

  const getNextKey = async (
    hash: HexString,
    prefix: HexString,
    key: HexString
  ): Promise<HexString | null> => {
    await asyncInitialBlock;
    const block = assertBlock(hash);
    if (isExhaustive(block.storageRoot, prefix))
      return nextKeyWithValue(block.storageRoot, prefix, key);

    const isDeletedInBlock = (candidate: HexString) => {
      const binKey = Binary.fromHex(candidate);
      return (
        getNode(block.storageRoot, binKey, binKey.length * 2)?.value === null
      );
    };

    let fromSource = await nextSourceKey(prefix, key);
    while (true) {
      const fromBlock = nextKeyWithValue(block.storageRoot, prefix, key);
      const skipsSourceKey =
        fromSource !== null &&
        (!fromBlock || fromSource < fromBlock) &&
        isDeletedInBlock(fromSource);
      if (!skipsSourceKey)
        return (
          [fromSource, fromBlock].filter((k) => k !== null).sort()[0] ?? null
        );
      fromSource = await nextSourceKey(prefix, fromSource!);
    }
  };

  const getStorageDiff = async (hash: HexString, baseHash?: HexString) => {
    const target = getBlock(hash);
    if (!target) {
      throw new Error(`Block not found`);
    }

    const base = getBlock(baseHash ?? target.parent);
    if (!base) {
      if (baseHash) {
        throw new Error(`Base block not found`);
      }
      return {};
    }
    const diff = getDiff(
      base.storageRoot,
      (await asyncInitialBlock).storageRoot,
      target.storageRoot
    );
    const softDeletedKeys = (node: StorageNode) =>
      getSoftDeletedDescendantKeys(node, new Uint8Array(), 0).map(Binary.toHex);
    const prevs = Object.fromEntries([
      ...softDeletedKeys(diff.prev).map((key) => [key, null] as const),
      ...getDescendantNodes(diff.prev, new Uint8Array(), 0).map(
        ({ key, node }) => [Binary.toHex(key), node.value] as const
      ),
    ]);

    const inserts = getDescendantNodes(diff.insert, new Uint8Array(), 0).map(
      ({ key, node }) => [Binary.toHex(key), node.value!] as const
    );
    const deletes = [
      ...softDeletedKeys(diff.insert),
      ...diff.deleteValues.map(({ key }) => Binary.toHex(key)),
    ].map((key) => [key, null] as const);

    return Object.fromEntries(
      [...inserts, ...deletes].map(([key, value]) => [
        key,
        { value, prev: prevs[key] },
      ])
    );
  };

  const newBlock: Chain["newBlock"] = async (params): Promise<Block> => {
    assertBlock(params.parent);
    assertFinalizedDescendant(params.parent);

    const block = await createBlock(chain, params);
    const existingBlock = getBlock(block.hash);
    if (existingBlock) {
      log.info(`Discarding new block ${block.hash}: it already exists`);
      return existingBlock;
    }

    // If the finalized has changed while we were building the block and this one
    // became pruned, then we should fail.
    assertFinalizedDescendant(params.parent);

    // Add block to blocks$
    blocks$.next({
      ...blocks$.getValue(),
      [block.hash]: block,
    });

    setBlockMeta(chain, block);

    // Emit newBlocks$ event
    newBlocks$.next(block.hash);

    // Update best block if it became the highest
    const previousBestHash = bestSrc$.getValue();
    const previousBest =
      previousBestHash && blocks$.getValue()[previousBestHash];
    if (!previousBest || previousBest.header.number < block.header.number) {
      bestSrc$.next(block.hash);
    }

    return block;
  };

  const hrmpEgressChannels = new Set<number>();

  const chain: Chain = {
    blocks$: blocks$.asObservable(),
    newBlocks$: newBlocks$.asObservable(),
    best$: best$,
    finalized$: finalized$,
    executor,
    logger,
    getBlock,
    newBlock,
    changeFinalized,
    storageStats,
    resetStats,
    setStorage,
    getStorage,
    getStorageBatch,
    getStorageDescendants,
    getNextKey,
    getStorageDiff,
    hrmpChannels: hrmpEgressChannels,
    openHrmpChannel: (recipientParaId) =>
      hrmpEgressChannels.add(recipientParaId),
  };

  return chain;
};

export const finalizedAndPruned$ = (chain: Chain) =>
  chain.finalized$.pipe(
    pairwise(),
    withLatestFrom(chain.blocks$),
    map(([[prev, next], blocks]) => {
      const finalized = [next];
      let blockHash = next;
      while (
        blocks[blockHash]?.parent !== prev &&
        blocks[blockHash]?.parent! in blocks
      ) {
        blockHash = blocks[blockHash]!.parent;
        finalized.push(blockHash);
      }
      finalized.reverse();

      const pruned: HexString[] = [];
      const pruneBranch = (hash: HexString) => {
        const block = blocks[hash];
        if (!block) return;
        pruned.push(hash);
        block.children.forEach(pruneBranch);
      };

      let i = 0;
      blockHash = prev;
      while (blockHash !== next) {
        const block = blocks[blockHash]!;
        for (const child of block.children) {
          if (child === finalized[i]) continue;
          pruneBranch(child);
        }
        blockHash = finalized[i]!;
        i++;
      }

      return {
        finalized,
        pruned,
      };
    })
  );
