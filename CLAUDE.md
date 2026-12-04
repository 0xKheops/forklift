# Forklift

A remake of [AcalaNetwork/chopsticks](https://github.com/AcalaNetwork/chopsticks) built with polkadot-api.

## Key Features

1. **Multiple forks**: Unlike chopsticks which has one single head, forklift supports multiple concurrent forks
2. **polkadot-api native**: Built entirely on polkadot-api instead of polkadot-js
3. **smoldot runtime execution**: All runtime calls execute locally via smoldot, not on the remote node
4. **New JSON-RPC spec first**: Uses the new archive RPC methods; the only legacy RPC is `state_getKeysPaged`, used when the remote supports it because the archive spec can't page through keys

## Architecture

### Source (`src/source.ts`)

Abstraction over where chain data comes from. A Source resolves a single block and supports storage queries relative to that block.

```typescript
interface Source {
  block: Promise<{
    blockHash: HexString;
    header: BlockHeader;
    body: Uint8Array[];
  }>;

  getStorage(key): Promise<Uint8Array | null>;
  getStorageBatch(keys): Promise<(Uint8Array | null)[]>;
  getStorageDescendants(prefix): Promise<Record<HexString, Uint8Array>>;
  getKeysPage?(prefix, startKey, count): Promise<HexString[]>; // first `count` keys after startKey; fewer means none remain
  getChainSpecData(): Promise<ChainSpecData>;
  destroy(): void;
}
```

**Design decisions:**

- `block` is a Promise (resolved asynchronously at init time) containing hash, header, and body
- `getKeysPage` is optional; `wsSource` implements it with `state_getKeysPaged` and rejects with `KeysPageUnsupportedError` only when the remote answers "method not found" (JSON-RPC `-32601`); other errors reach the caller and paging stays on. `forkliftSource` implements it with the parent fork's `chain.getNextKey`, so a fork of a fork pages keys instead of loading whole prefixes
- `wsSource.getStorageBatch` reads values in bulk with `state_queryStorageAt`, 200 keys per request, 16 requests at a time, keeping the order of `keys`. Answers are matched to keys in lowercase, so keys given in any hex case read the same; a key the answer leaves out is read on its own. A remote that answers "method not found" gets one single-key request per key from then on, at most 64 in flight across all batches; once one of a batch's reads fails, its reads still queued aren't sent (`archive_v1_storage`, or `state_getStorage` on a remote without archive methods): some archive nodes (Bittensor) never finish a storage request that asks for several keys
- Requests `wsSource` sends itself (`state_getKeysPaged`, `state_queryStorageAt`, `state_getStorage`) retry on the rate limit errors `-32004` (Bittensor archive) and `-32999` (a node started with `--rpc-rate-limit`) after the `data.retry_after_ms` the remote asks for when it is a non-negative number, or else after 0.5 s doubling, never more than 8 s, up to 10 times (about a minute), then fail
- A remote without the `archive_v1_*` methods (a pruned node) works through `@polkadot-api/ws-middleware`, which answers the archive calls with legacy ones (`chain_getBlockHash`, `chain_getHeader`, `chain_getBlock`, `state_call`). Single values skip it: on every read `wsSource` checks `rpc_methods`, which the middleware answers for the current connection without asking the remote, and reads them with `state_getStorage` itself when `archive_v1_storage` is missing, so rate limited reads are retried. Such a node discards state older than its pruning window, so the fork's block must stay inside it for the whole run
- Returns `Uint8Array` not hex strings — binary-first
- `destroy()` disconnects the underlying client
- No `getCode()` — runtime code is just storage at key `:code` (`0x3a636f6465`)
- No `call()` — runtime calls happen locally via smoldot

**Source types:**

- `createRemoteSource(url, { atBlock? })` — connects to a polkadot-sdk node via WebSocket; `atBlock` can be a block number or hex hash
- `createGenesisSource()` — creates chain from scratch with provided storage (TODO)
- `cachedSource(source, { dir, logger? })` — wraps any source and keeps its reads on disk (see below)
- `prefetchedSource(source, { file, logger? })` — wraps any source and prefetches, at startup, the reads earlier runs listed (see below)

### Cached Source (`src/cached-source.ts`)

Wraps a `Source` so remote reads survive restarts. Built for CI, where a cold fork of a big chain pays one remote round trip per storage read.

- One append-only NDJSON file per resolved block hash: `<dir>/<blockHash>.ndjson`. The cache only makes sense for a fixed block, so callers pin `atBlock`; an unpinned fork starts a new file whenever finalized moves
- Each line is one `CacheRecord`, values hex encoded:
  - `{ type: "value", key, value | null }` — from `getStorage` and each key of `getStorageBatch`
  - `{ type: "descendants", prefix, entries }` — from `getStorageDescendants`
  - `{ type: "keysPage", prefix, startKey, count, keys }` — from `getKeysPage`
- The file is read once, line by line, on the first read (after `block` resolves); later lines win. Lines that fail to parse, or parse to something other than a record with the fields of its type, are skipped, so a crash mid-write only loses that record. Each record is written as a newline, its JSON and a newline, so it starts on its own line even after another writer's torn append; replay skips the blank lines this leaves
- Hits are served from memory without touching the inner source; `getStorageBatch` only asks the source for the missing keys
- Each record is written with one synchronous append, so concurrent reads can't interleave lines and a record is on disk once its read resolves
- A cache that can't be read or opened for append (read-only volume, missing permissions, `dir` is a file) logs a warning and is used as far as it works: a readable file is still replayed, an unwritable one is not written. A failed append (disk full, file size limit) logs one warning and stops writing to that file; reads keep working from memory and the inner source. `destroy()` stops writes before it closes the file, so a read that resolves later writes nothing, and it can be called more than once
- `getKeysPage` is exposed only when the inner source has it; its errors (`KeysPageUnsupportedError`) pass through uncached
- `block`, `getChainSpecData` and `archive` go to the inner source: a warm start still makes four requests: the method list (`rpc_methods`), the block hash by height, the header and the body
- Uses `node:fs`, so it runs under Bun and Node (the published CLI runs on Node). For that reason `src/index.ts` doesn't export it: the package entry is also the `browser` entry. The CLI imports it from `src/cached-source.ts`, and `src/index.test.ts` fails if the entry pulls in a Node built-in

- The NDJSON file handling (tolerant replay, newline-framed appends, warn-and-continue on unreadable or unwritable files) lives in `src/record-file.ts` (`openRecordFile`), shared with `prefetchedSource`

### Prefetched Source (`src/prefetched-source.ts`)

Wraps a `Source` so a fork of the latest block loads the storage earlier runs read in bulk at startup, instead of one remote read at a time. Built for CI on a live fork, where the block changes on every run and `cachedSource` can't help.

- The file is an append-only NDJSON list of the reads forks made, keys only, not tied to a block: `{ type: "value", key }` and `{ type: "keysPage", prefix, startKey, count }`
- On creation, once `block` resolves, it reads the list and fetches every listed value with `getStorageBatch`, 200 keys per call, and every listed key page with `getKeysPage`, 16 calls at a time, at the fork's block. Each call's keys are served as soon as that call answers, so a slow or failed call only holds its own keys. Logs `prefetched the read list` with counts and time when done
- A read of a listed value or page waits for its prefetch, then is served from memory; a read that isn't listed goes to the inner source right away and is appended to the list once, so the next run prefetches it
- A failed prefetch call logs a warning; the reads it would have served go to the inner source
- `getStorageDescendants` passes through unrecorded; `getKeysPage` is exposed only when the inner source has it
- One fork writes a list at a time. Two forks sharing a file may append the same read twice; replay drops the duplicate
- The list keeps keys that no longer exist or only mattered at one block (the read of such a key is cheap: it comes back `null` in the bulk read); delete the file to start over
- Uses `node:fs` and is kept out of `src/index.ts`, like `cachedSource`

### Storage (`src/storage.ts`)

Immutable 16-way radix trie (nibble-based) for efficient storage management with structural sharing.

```typescript
interface StorageNode {
  hash: Uint8Array; // Blake2128 hash of node contents
  children: Array<StorageNode>; // 16 children (one per nibble)
  value?: Uint8Array | null; // null = soft deleted
  exhaustive?: boolean; // true = all descendants loaded from source
}
```

**Key functions:**

- `createRoot()` — create empty trie
- `insertValue(root, key, nibbles, value)` — returns new trie with value inserted
- `deleteValue(root, key, nibbles)` — soft delete: leaves a `null` value at the key, creating the node when the key was never loaded, so later reads don't fall back to the source
- `getNode(root, key, nibbles)` — traverse to node at key
- `getDiff(base, initialRoot, other)` — compute storage diff between two tries
- `getDescendantNodes(node, prefix, nibbles)` — get all nodes with values under a prefix
- `getNextKeyWithValue(node, after, path?, nibbles?)` — smallest key with a value under `node` (the node at `path`, `nibbles` deep) that sorts after `after`; the chain passes the prefix node so keys outside the prefix are never scanned
- `forEachDescendant(root, cb)` — iterate all descendant nodes (used for marking exhaustive)

**Design decisions:**

- Immutable updates with structural sharing — inserting returns a new root
- Soft deletes (value = null) to distinguish "deleted" from "not loaded"
- `exhaustive` flag marks when all descendants have been fetched from source
- `exhaustive` must be preserved through insert/delete operations on path nodes
- Hash computed via Blake2128 for quick equality checks

### Chain (`src/chain.ts`)

Manages the block tree with multiple forks. Uses RxJS observables.

```typescript
interface Block {
  hash: HexString;
  parent: HexString; // 0x000...000 for initial block
  height: number;
  code: Uint8Array;
  storageRoot: StorageNode; // Immutable trie root for this block's state
  header: BlockHeader; // Decoded block header
  body: Uint8Array[]; // Block extrinsics
  runtime: RuntimeVersion; // Runtime version info
  hasNewRuntime?: boolean; // Flag indicating runtime upgrade
  children: HexString[]; // Child block hashes (for fork management)
}

interface Chain {
  blocks$: Observable<Record<HexString, Block>>;
  newBlocks$: Observable<HexString>; // Emits when new blocks are added
  best$: Observable<HexString>;
  finalized$: Observable<HexString>;

  getBlock(hash): Block | undefined;
  newBlock(type, params: CreateBlockParams): Promise<Block>;
  changeBest(hash): void;
  changeFinalized(hash): void;
  setStorage(hash, changes): void; // changes: Record<HexString, Uint8Array | null> — null = delete

  // Storage queries (lazy-load from source)
  // Return StorageNode to expose hash for merkle proofs
  getStorage(hash, key): Promise<StorageNode>;
  getStorageBatch(hash, keys): Promise<StorageNode[]>;
  getStorageDescendants(hash, prefix): Promise<Record<HexString, StorageNode>>;
  getNextKey(hash, prefix, key): Promise<HexString | null>; // next key under prefix after key

  // Returns diff relative to parent (or baseHash), with prev value when known
  getStorageDiff(
    hash,
    baseHash?
  ): Promise<
    Record<string, { value: Uint8Array | null; prev?: Uint8Array | null }>
  >;

  // HRMP: open egress channels injected into the relay proof every block
  hrmpChannels: Set<number>; // recipient para IDs
  openHrmpChannel(recipientParaId: number): void;
}
```

**Design decisions:**

- `createChain(source, executor, logger, { subMapPrefixes? })` is synchronous — returns chain immediately, initial block loads lazily
- Each block has its own `storageRoot` trie — forks get independent state
- Block also has `body: Uint8Array[]` (extrinsics from source block, then built blocks)
- Storage is **lazy-loaded**: queries check block's trie first, then fall back to source
- The `initialBlock.storageRoot` is mutated as data loads from source
- Newer blocks check both their own trie AND initialBlock's trie (for newly loaded data)
- `setStorage` directly modifies a block's storageRoot (for staging changes); `null` values trigger soft-deletes
- Loading descendants from the source never overwrites values already in `initialBlock.storageRoot`, so `setStorage` changes on the initial block survive
- `getStorageDescendants` on a prefix that isn't exhaustive first fetches the first key page of the prefix, as a walk does. When that page holds the whole prefix, the values load through the shared pending reads and the source's `getStorageDescendants` isn't called. Prefixes of `KEYS_PAGE_SIZE` keys or more, failed listings and sources without `getKeysPage` fall back to `getStorageDescendants`
- `getStorage` and `getStorageBatch` share pending source reads: a key whose read is in flight is not requested again, every caller waits for the same read. Each key is read with its own `source.getStorage`, at most 64 at a time per call, and settles on its own, so a stalled or failed read of one key doesn't hold up the other keys of the same call. The value is stored when the read resolves, unless the key was written meanwhile, so the write wins. Overlapping runtime calls often miss the same uncached key a millisecond apart
- A point read (`getStorage` or `getStorageBatch`) first answers keys under an exhaustive item prefix locally (absent keys included). For the other keys it asks the source right away and, in parallel, for each key longer than a storage item prefix (32 bytes: pallet and item hashes), fetches the first key page of that item prefix, through the same page cache as walks, so once per item. The read returns as soon as its own source read resolves, or earlier when the item load covers every key; a failed own read fails it without waiting for the item load. When the page holds the whole item (fewer than `KEYS_PAGE_SIZE` keys, empty items included), the chain loads every value of the item at once and marks it exhaustive, as for the first page of a walk, so later reads into the item, absent keys included, are local. For larger items, failed listings and sources without `getKeysPage`, the read's own request answers; this path never calls `getStorageDescendants`, which hangs on the Bittensor archive node for maps above about 10 entries
- `getNextKey` walks keys lazily: when the prefix is exhaustive in the block's (or initial block's) trie it answers from the trie; otherwise it merges the next source key (skipping keys soft-deleted in the block, but only up to the block's own next key) with the next key that has a value in the block's trie. A `key` that sorts before `prefix` starts the walk at `prefix` itself
- A point read into a map with two or more key parts can load the whole sub-map, the entries that share every key part but the last (`AlphaV2(hotkey, coldkey, *)`). The chain gets the key layout as a function, `subMapPrefixes(initialBlock) => Promise<SubMapPrefixOf>`, with `SubMapPrefixOf = (key) => HexString | null`; forklift builds it from the initial block's metadata (`getSubMapPrefixes` in `src/codecs.ts`, `src/storage-layout.ts`), and until it resolves, or without it, no sub-map loads. The chain counts misses per sub-map prefix, distinct keys read from the source and not already in flight (a batch naming one key twice counts it once). On the second miss into a sub-map, after its item's first key page, it lists the sub-map with `SourceKeys.keysUnder`, through the same page cache as walks, as many pages as it takes while it has fewer than `10 * KEYS_PAGE_SIZE` keys (sub-maps of that many keys or more stay on point reads, even when a page a walk left in the cache ends the listing). It then reads the values of the listed keys and of the prefix in bulk, `source.getStorageBatch` with 200 keys per call, registered in the shared pending reads. A point read of one of those keys also sends its own `getStorage`, one request shared by every concurrent reader of the key, and answers with whichever of the two answers first, so a stalled bulk call never holds it; this costs one extra request per distinct key read while its bulk value is pending, none once the bulk call answers. A failed bulk call, one that throws synchronously included, falls back to one `getStorage` per key, at most 64 of these fallback reads in flight across the chain. Values are stored without overwriting loaded or written keys and the prefix is marked exhaustive once every value is in, so later reads into the sub-map, absent keys included, are local. Reads in flight keep their own request and return as soon as it answers, as with item loading. Each sub-map loads at most once: a failed listing or a sub-map over the limit stays on point reads. Sources without `getKeysPage`, or whose remote rejects it, don't load sub-maps. Items under `KEYS_PAGE_SIZE` keys still load whole on the first read, so their sub-maps never load on their own
- The key layout comes from the initial block's metadata only. Every source read is a read of the fork's block, whose layout that metadata describes, so a runtime upgrade in a later block can't make a load wrong: any prefix is a valid range of source keys, and only the choice of which prefix to load could be off
- Source keys come from `getKeysPage`, cached per prefix in pages of `KEYS_PAGE_SIZE` (`src/source-keys.ts`), so walking a page costs one request. When the first page of a walk holds the whole prefix (it starts at or before the prefix and has fewer than `KEYS_PAGE_SIZE` keys, possibly none), the chain reads the values of those keys and of the prefix itself through the shared pending reads (keys already loaded or in flight aren't requested again, except keys waiting on a sub-map's bulk call, which get their own single read, up to 64 at a time per call), stores them in the initial block's trie without overwriting loaded keys, and marks the prefix exhaustive once every value is in, so the rest of the walk and the value reads are local. Sources without it, or whose remote rejects it (`KeysPageUnsupportedError`, logged once), load the whole prefix with `getStorageDescendants` instead
- `Chain.newBlock` takes a `type` and a `CreateBlockParams` (parent, transactions, xcm, storage, disableOnIdle, unsafeBlockHeight); `storage` overrides are applied to the parent trie before block execution so the runtime sees them
- `changeFinalized` validates the block is a descendant of current finalized, updates best if needed
- `changeBest` validates the block is a descendant of finalized
- Storage methods return `StorageNode` (not raw bytes) to expose hash for merkle proofs
- `newBlocks$` emits block hashes as they're added (used by RPC subscriptions)
- `getBlock` provides synchronous access to loaded blocks
- `getStorageDiff` compares against parent by default, or a specified `baseHash`
- `getStorageDiff` reports every deleted key, including keys never loaded from source; `prev: undefined` means the previous value is unknown, `prev: null` means the key was absent
- No block pruning — forklift is for short-lived test scenarios, not long-running nodes
- `hrmpChannels` holds para IDs that this chain has open outbound HRMP channels to; injected into `set_validation_data` relay proof every block so the runtime allows outbound XCM

**`finalizedAndPruned$`** is a helper observable exported from chain.ts that emits `{ finalized: HexString[], pruned: HexString[] }` whenever finalization advances, used by chainHead_v1_follow.

### Codecs (`src/codecs.ts`)

Metadata-driven dynamic codec building. Fetches and caches runtime metadata per block.

**Key functions:**

- `setBlockMeta(chain, block)` — fetches metadata (`Metadata_metadata_at_version` v15) for a block; reuses parent's metadata if runtime hasn't changed. Must be called after each new block is added to the chain.
- `getConstant(block, pallet, entry)` — decode a runtime constant from metadata
- `getStorageCodecs(block, pallet, entry)` — build storage key/value codecs for a storage entry
- `getTxCodec(block, pallet, tx)` — build call codec for a transaction
- `getCallCodec(block, pallet, api)` — build codec for a runtime API call
- `getCallData(block, pallet, tx, params)` — encode call data (pallet index + encoded args)
- `getExtrinsicDecoder(block)` — get an extrinsic decoder using `@polkadot-api/tx-utils`
- `getSubMapPrefixes(block)` — the block's `SubMapPrefixOf`: for a key of a map with two or more key parts, the key without its last part. Built by `subMapPrefixes(lookup)` (`src/storage-layout.ts`) from each map's hashers: opaque ones (`Blake2_128`, `Twox128`: 16 bytes; `Blake2_256`, `Twox256`: 32) have a fixed length, the concat ones (`Blake2_128Concat`: 16, `Twox64Concat`: 8, `Identity`: 0) are followed by the key part's SCALE encoding, whose length is the number of bytes the key type's codec reads when decoding it (re-encoding the decoded value can give another length, as for a String starting with U+FEFF). Keys that don't fit the layout have no sub-map
- `unsignedExtrinsic(callData)` — wrap call data as a bare (unsigned) extrinsic

### Forklift (`src/forklift.ts`)

The main entry point that mocks a polkadot-sdk node.

```typescript
interface Forklift {
  serve: JsonRpcProvider; // JSON-RPC server for clients to connect
  newBlock(opts?): Promise<HexString>; // Returns hash of the new block
  changeBest(hash): Promise<void>;
  changeFinalized(hash): Promise<void>;
  setStorage(hash, changes): Promise<void>;
  getStorageDiff(
    hash,
    baseHash?
  ): Promise<
    Record<string, { value: Uint8Array | null; prev?: Uint8Array | null }>
  >;
  changeOptions(opts): void; // Dynamically update ForkliftOptions
  destroy(): void;
}

interface NewBlockOptions {
  parent: HexString;
  unsafeBlockHeight?: number;
  disableOnIdle: boolean;
  storage: Record<HexString, Uint8Array | null>; // applied before block is produced
}

interface ForkliftOptions {
  buildBlockMode: DelayMode; // manual | timer(ms)
  finalizeMode: DelayMode; // manual | timer(ms)
  disableOnIdle?: boolean;
  mockSignatureHost?: (signature: Uint8Array) => boolean;
}
```

**`DelayMode`** is `Enum<{ manual: undefined; timer: number }>`:

- `Enum("manual")` — blocks/finalization only happen on explicit calls
- `Enum("timer", ms)` — auto-triggers after delay in milliseconds (0 = instant)

**Defaults:** `buildBlockMode: timer(100)`, `finalizeMode: timer(2000)`

**Block production flow:**

- `newBlock()` is serialized via a queue (`buildBlockQueue`) — concurrent calls wait
- Transactions are fetched from the tx pool automatically (not exposed in `NewBlockOptions`)
- XCM messages are handled internally by the XCM routing layer (not exposed in `NewBlockOptions`)
- `storage` overrides in `NewBlockOptions` are applied to the parent block's trie _before_ `createBlock` runs, so the runtime sees them during execution
- If `automatic=true` and no transactions or pending XCM messages exist, the block is skipped
- After building, best is updated if the new block is taller than current best
- Finalization uses a timer (or is immediate if `finalizeMode.timer === 0`)
- `changeFinalized` clears pending finalization timers before applying

**Transaction pool integration:**

- `txPool.txAdded$` triggers automatic block production (respecting `buildBlockMode`)
- `blocksEnqueued` counter prevents duplicate automatic triggers

**XCM message queues** in `forklift.ts`:

- `dmpSubject` / `dmpMsgQueue` — DMP messages accumulate and flush per block
- `umpSubject` / `umpMsgQueues` — UMP messages accumulate per paraId; flushed via `pushUmp()` before each block
- `hrmpSubject` / `hrmpMsgQueues` — HRMP messages accumulate per senderId; flushed per block
- All three subjects also trigger auto block production when messages arrive
- On block build failure, queued messages are restored

### Transaction Pool (`src/txPool.ts`)

Validates and orders transactions for inclusion in blocks.

```typescript
interface TxPool {
  addTx(tx: Uint8Array): Promise<void>;
  getTxsForBlock(block: Block): Promise<Uint8Array[]>;
  destroy(): void;
  txAdded$: Observable<void>;
}
```

**Design decisions:**

- Transactions are validated via `TaggedTransactionQueue_validate_transaction` against alive blocks (finalized + its descendants)
- Each block maintains its own tx pool (inherited from parent, minus included txs)
- Pruned blocks' tx pools are cleared
- `getTxsForBlock` awaits all pending validations, prunes invalid txs, then topologically sorts by `requires`/`provides` tags, with priority-based ordering within groups
- `txAdded$` emits after a tx is added, allowing forklift to auto-build blocks

### Pre-queries (`src/prequeries.ts`)

Pre-fetches storage ranges needed during block building to reduce latency.

- Runs once on finalized block at startup
- Pre-fetches `Mmr.Nodes` and `Paras.Heads` storage descendants

### Executor (`src/executor.ts`)

Wrapper around `@acala-network/chopsticks-executor` (smoldot-based WASM executor) for running runtime API calls locally.

```typescript
// Run a runtime API call
const result = await runRuntimeCall({
  chain,
  hash: blockHash,
  call: "Metadata_metadata_at_version",
  params: "0x0f", // SCALE-encoded version 15
  storageOverrides: Record<HexString, HexString | null>, // ephemeral overlay
  mockSignatureHost: boolean,
});

// Returns { result, storageDiff, offchainStorageDiff, runtimeLogs }

// Get runtime version from code bytes
const version = await getRuntimeVersion(codeBytes);
```

**`storageOverrides`** is an in-memory overlay applied before chain storage lookups — used during block building to pass accumulated state changes between runtime calls.

**JsCallback implementation:**

- `getStorage` — checks `storageOverrides` first, then delegates to `chain.getStorage`
- `getNextKey` — asks the storage for the next key (`RuntimeCallParams.storage.getNextKey`, backed by `chain.getNextKey`), skipping keys the overlay deletes until it passes the next key the overlay sets, and returns the smaller of the two
- `offchainTimestamp` — returns `Date.now()`
- `offchainRandomSeed` — returns crypto random bytes
- `offchainGetStorage`, `offchainSubmitTransaction` — not implemented (return undefined/false)

### JSON-RPC Server (`src/serve.ts`)

Creates a `JsonRpcProvider` that routes requests to RPC method handlers.

```typescript
const createServer = (ctx: ServerContext): JsonRpcProvider
// ServerContext = { source, chain, txPool, newBlock }
```

**Implemented methods:**

| Method                           | File              |
| -------------------------------- | ----------------- |
| `chainHead_v1_follow`            | chainHead_v1.ts   |
| `chainHead_v1_unfollow`          | chainHead_v1.ts   |
| `chainHead_v1_header`            | chainHead_v1.ts   |
| `chainHead_v1_body`              | chainHead_v1.ts   |
| `chainHead_v1_storage`           | chainHead_v1.ts   |
| `chainHead_v1_call`              | chainHead_v1.ts   |
| `chainHead_v1_stopOperation`     | chainHead_v1.ts   |
| `chainHead_v1_unpin`             | chainHead_v1.ts   |
| `chainSpec_v1_chainName`         | chainSpec_v1.ts   |
| `chainSpec_v1_genesisHash`       | chainSpec_v1.ts   |
| `chainSpec_v1_properties`        | chainSpec_v1.ts   |
| `transaction_v1_broadcast`       | transaction_v1.ts |
| `transaction_v1_stop`            | transaction_v1.ts |
| `dev_newBlock`                   | dev.ts            |
| `dev_setStorage`                 | dev.ts            |
| `forklift_xcm_attach_relay`      | forklift_xcm.ts   |
| `forklift_xcm_attach_sibling`    | forklift_xcm.ts   |
| `forklift_xcm_consume_dmp`       | forklift_xcm.ts   |
| `forklift_xcm_push_ump`          | forklift_xcm.ts   |
| `forklift_xcm_push_hrmp`         | forklift_xcm.ts   |
| `forklift_xcm_open_hrmp_channel` | forklift_xcm.ts   |
| `rpc_methods`                    | serve.ts (inline) |

**Design decisions:**

- Each connection maintains its own context (subscriptions, pinned blocks)
- Routes to handlers in `src/rpc/` directory

### chainHead_v1 RPC Methods (`src/rpc/chainHead_v1.ts`)

**`chainHead_v1_follow`**

- Creates subscription with pinned blocks tracking
- Sends `initialized` event with finalized blocks (up to 5 ancestors) and their children
- Emits `newBlock`, `bestBlockChanged`, `finalized` events
- Sends `stop` event if blocks arrive non-sequentially (gaps in block numbers)
- Tracks operations per subscription

**`chainHead_v1_header`**

- Returns SCALE-encoded block header
- Validates block is pinned in subscription

**`chainHead_v1_body`**

- Returns block body (extrinsics) as hex strings via `operationBodyDone`

**`chainHead_v1_storage`**

- Supports `value`, `hash`, `closestDescendantMerkleValue`, `descendantsValues`, `descendantsHashes` query types
- Returns async operation with `operationStorageItems` events and `operationStorageDone` on completion
- TODO: child trie support, pagination

**`chainHead_v1_call`**

- Executes runtime API calls via executor
- Returns `operationCallDone` with output or `operationError` on failure

**`chainHead_v1_unpin`**

- Validates no duplicate hashes in request
- Removes hashes from pinned set

**`chainHead_v1_stopOperation`**

- Cancels an in-progress operation by unsubscribing

**RPC Utilities (`src/rpc/rpc_utils.ts`)**

- `Connection` interface with subscription context
- `ServerContext` type: `{ source, chain, txPool, newBlock }`
- `RpcMethod` type definition
- Helpers: `getParams()`, `getUuid()`, `respond()`, `errorResponse()`

### Block Builder (`src/block-builder/`)

Creates new parachain/relay chain blocks by executing runtime APIs.

**`create-block.ts`**

Orchestrates block creation:

1. `timestampInherent` — generate `Timestamp.set`
2. `setValidationDataInherent` — generate `ParachainSystem.set_validation_data` (parachain only, returns null if not applicable)
3. `paraInherentEnterInherent` — generate `ParaInherent.enter` (relay chain only, returns null if not applicable)
4. User transactions (from tx pool or explicit)
5. `Core_initialize_block` → `BlockBuilder_apply_extrinsic` (for each) → `BlockBuilder_finalize_block`

Storage changes accumulate in `storageOverrides` across all runtime calls.

**`disableOnIdle`** — before `BlockBuilder_finalize_block`, temporarily sets `System.BlockWeight` to `BlockWeights.max_block` via storage override, preventing `on_idle` hooks (e.g. rebagging) from running. The override is reverted after finalization so the real weight is recorded.

**Digest handling** — `buildNextDigests` increments the slot by 1 for each new block:

- AURA: replaces `preRuntime` digest slot value with `currentSlot + 1`
- BABE: decodes `BabePreDigest` variant, updates slot field
- Other digests are passed through unchanged

**`set-validation-data.ts`**

- Generates the `ParachainSystem.set_validation_data` inherent required for every parachain block
- Extracts previous validation data from parent block's body
- Injects parent header into relay chain proof as `Paras::Heads(paraId)` to signal block inclusion
- Uses chopsticks-executor's `decode_proof`/`create_proof` for Merkle trie manipulation
- Preserves `PRESERVE_PROOFS` (BABE epoch/slot/randomness, Configuration.ActiveConfig) from existing proof
- Updates `relay_parent_descendants` headers to maintain chain integrity after state root change
- **DMP**: updates `Dmp::DownwardMessageQueueHeads(paraId)` MQC hash for each injected DMP message; passes messages in `inbound_messages_data.downward_messages.full_messages`
- **HRMP ingress**: updates `Hrmp::HrmpIngressChannelsIndex(paraId)` and `Hrmp::HrmpChannels(sender, paraId)` MQC head for each injected message; passes messages in `inbound_messages_data.horizontal_messages.full_messages`
- **HRMP egress**: injects `Hrmp::HrmpEgressChannelsIndex(paraId)` and `Hrmp::HrmpChannels(paraId, recipient)` entries for all `chain.hrmpChannels`; if a channel isn't in the original proof a `DEFAULT_CHANNEL` entry is synthesised so the runtime allows outbound XCM
- MQC hash formula (same for DMP and HRMP): `Blake2256(encode({ prev_head, sent_at, msg_hash: Blake2256(Binary.toOpaque(data)) }))`
- Storage keys use `Twox64Concat` for para IDs; HRMP channel key uses `Twox64Concat(u32(sender) ++ u32(receiver))`

**`para-enter.ts`**

- Generates the `ParaInherent.enter` inherent for relay chain blocks
- Encodes parent header using `runtimeBlockHeader` (runtime-native format, different from polkadot-api's `BlockHeader`)
- Passes empty bitfields, backed_candidates, and disputes

**`timestamp.ts`**

- Generates the `Timestamp.set` inherent with incremented timestamp

**`slot-utils.ts`**

- `getCurrentSlot` — derives current slot from `Timestamp.Now` / slot duration
- `getSlotDuration` — checks BABE, AsyncBacking, or AURA slot duration constants
- `getCurrentTimestamp` — reads `Timestamp.Now` storage with fallback to `Date.now()`
- `runtimeBlockHeader` — codec for the runtime-native block header format (used in SCALE encoding for runtime calls)

### XCM (`src/xcm.ts`)

Cross-chain message passing between forklift instances. Three transports are supported.

**DMP (Downward Message Passing — relay → parachain)**

`attachRelay(relayClient, parachainClient, chain, xcm)` wires a parachain to a relay chain forklift:

- Watches `Dmp.DownwardMessageQueues(paraId)` on the relay; new messages are pushed via `xcm.pushDmp` and consumed on the relay via `forklift_xcm_consume_dmp` (because forklift's fake `ParaInherent.enter` doesn't drain them automatically)
- Watches `ParachainSystem.UpwardMessages` on the parachain; pushes to relay via `forklift_xcm_push_ump`

**UMP (Upward Message Passing — parachain → relay)**

`pushUmp(chain, paraId, messages)` writes directly into the relay chain's `MessageQueue` pallet storage:

- Writes a new `MessageQueue.Pages` entry with a heap of messages (`[u32 length | high bit = is_processed][payload]` per message)
- Writes/updates `MessageQueue.BookStateFor(Ump(Para(paraId)))`
- "Jumps the queue": sets `MessageQueue.ServiceHead` to this origin, fixing `ready_neighbours` of both the new book and the existing head
- Applied to finalized block and all its descendants so no message is lost on reorgs
- Processed by `MessageQueue` during `on_idle` — do **not** use `disableOnIdle` on the relay chain if you want UMP messages executed in the same block

**HRMP (Horizontal Relay-routed Message Passing — parachain → parachain)**

Direct para-to-para without relay chain involvement:

`attachSibling(siblingClient, selfClient, chain, xcm)` sets up bidirectional watching:

- Calls `chain.openHrmpChannel(siblingParaId)` locally and `forklift_xcm_open_hrmp_channel(selfParaId)` on the sibling — both sides get the channel in their relay proof from the next block onwards
- **Sibling → Self**: watches `ParachainSystem.HrmpOutboundMessages` on the sibling, filters by `recipient === selfParaId`, pushes via `xcm.pushHrmp(siblingParaId, messages)`
- **Self → Sibling**: watches `ParachainSystem.HrmpOutboundMessages` on self, filters by `recipient === siblingParaId`, pushes to sibling via `forklift_xcm_push_hrmp(selfParaId, messages)`
- `HrmpOutboundMessages` is automatically cleared by `ParachainSystem::on_initialize` at the start of each new block — no manual consume needed
- Messages are processed by `MessageQueue` during `on_idle` on the receiving chain — do **not** use `disableOnIdle` if you want HRMP executed in the same block

### Dev RPC (`src/rpc/dev.ts`)

- `dev_newBlock` — triggers block production, accepts optional `parent` and `unsafeBlockHeight`
- `dev_setStorage` — applies storage overrides to best (or specified) block; accepts array of `[key, value | null]` pairs

### chainSpec_v1 RPC (`src/rpc/chainSpec_v1.ts`)

Delegates to `source.getChainSpecData()` for chain name, genesis hash, and properties.

### CLI (`cli.ts`)

Entry point for the `forklift` command. Built with `commander`.

```
forklift <url> [options]
```

| Option                | Description                           | Default          |
| --------------------- | ------------------------------------- | ---------------- |
| `-b, --block <block>` | Block number or hash to fork from     | latest finalized |
| `-p, --port <port>`   | Port to listen on                     | `3000`           |
| `--cache <dir>`       | Keep remote reads in `<dir>`          | no cache         |
| `--prefetch <file>`   | Prefetch the reads listed in `<file>` | no prefetch      |

- Block option: numeric strings are parsed as block numbers, anything else treated as a hex hash
- Starts a `createWsServer` on the given port and logs the listening address
- `--cache` wraps the remote source with `cachedSource`; config files set it per chain with `cache: <dir>`, and `--cache` given with `--config` is ignored with a warning
- `--prefetch` wraps the (cached) remote source with `prefetchedSource`; config files set it per chain with `prefetch: <file>`, and `--prefetch` given with `--config` is ignored with a warning. Both CLI paths build the source with `remoteSource` (`cli/source.ts`)
- Registered as `bin.forklift` in `package.json`; install with `bun link`

## Dependencies

- `@polkadot-api/substrate-client` — Low-level substrate RPC client
- `@polkadot-api/metadata-builders` — Dynamic codec building from metadata (`getDynamicBuilder`, `getLookupFn`)
- `@polkadot-api/substrate-bindings` — SCALE codecs, `BlockHeader`, `Binary`, `Blake2256`, `blockHeader`, `decAnyMetadata`, `unifyMetadata`
- `@polkadot-api/tx-utils` — Extrinsic decoding
- `@polkadot-api/ws-provider` + `@polkadot-api/ws-middleware` — WebSocket transport
- `@acala-network/chopsticks-executor` — smoldot-based WASM executor for runtime calls
- `polkadot-api` — `createClient`, `Binary`, `Enum`, `HexString`, `BlockHeader`
- `rxjs` — Reactive streams for chain state
- `commander` — CLI argument parsing

## Implementation Status

- [x] `Source` interface defined
- [x] `createRemoteSource` implemented using archive API
- [ ] Genesis source
- [x] `cachedSource` — on-disk cache of source reads per block hash (CLI `--cache`, config `cache`)
- [x] `prefetchedSource` — prefetch the reads earlier runs listed (CLI `--prefetch`, config `prefetch`)
- [x] `Storage` trie implementation
- [x] Sub-map loading — the whole sub-map of a large map on the second read into it, key layout from metadata
- [x] `Chain` data structures and observables
- [x] `Chain.changeBest`, `changeFinalized`, `setStorage`
- [x] `Chain.getStorage`, `getStorageBatch`, `getStorageDescendants`, `getStorageDiff`
- [x] `Chain.newBlock` — block creation with inherents
- [x] `Forklift` — full wiring with tx pool, auto block building, finalization timers
- [x] `Executor` — runtime API calls via chopsticks-executor
- [x] `Codecs` — dynamic metadata-driven codec building
- [x] `TxPool` — transaction validation, ordering, and automatic block triggering
- [x] `Prequeries` — background prefetch of Mmr.Nodes and Paras.Heads
- [x] JSON-RPC server (`serve`)
- [x] `chainHead_v1_follow`, `chainHead_v1_header`, `chainHead_v1_body`, `chainHead_v1_storage`, `chainHead_v1_call`, `chainHead_v1_unpin`, `chainHead_v1_stopOperation`, `chainHead_v1_unfollow`
- [x] `chainSpec_v1_chainName`, `chainSpec_v1_genesisHash`, `chainSpec_v1_properties`
- [x] `transaction_v1_broadcast`, `transaction_v1_stop`
- [x] `dev_newBlock`, `dev_setStorage`
- [x] Relay chain support (`ParaInherent.enter` inherent)
- [x] `disableOnIdle` option to skip on_idle hooks during block production
- [x] AURA and BABE digest slot handling
- [x] CLI (`cli.ts`) — `forklift <url>` command via `commander`
- [x] XCM DMP (relay → parachain) via `forklift_xcm_attach_relay` / `forklift_xcm_consume_dmp`
- [x] XCM UMP (parachain → relay) via `forklift_xcm_push_ump` — writes to `MessageQueue` pallet directly
- [x] XCM HRMP (parachain ↔ parachain) via `forklift_xcm_attach_sibling` / `forklift_xcm_open_hrmp_channel` / `forklift_xcm_push_hrmp`
- [ ] `chainHead_v1_storage` child trie support
- [ ] `chainHead_v1_storage` pagination

## Usage

```typescript
import { forklift } from "./src/forklift";
import { wsSource } from "./src/source";
import { Enum } from "polkadot-api";

const f = forklift(wsSource("wss://rpc.polkadot.io"), {
  disableOnIdle: true,
  buildBlockMode: Enum("timer", 100),
  finalizeMode: Enum("timer", 2000),
});

const hash = await f.newBlock();
console.log("new block:", hash);
```

## Runtime

- Uses Bun as the JavaScript runtime
- TypeScript with strict mode
- Run with `bun run index.ts`
- CLI: `bun cli.ts <url>` or `forklift <url>` after `bun link`
- Type check with `bunx tsc --noEmit`
