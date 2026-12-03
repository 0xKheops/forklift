# Forklift

A remake of [AcalaNetwork/chopsticks](https://github.com/AcalaNetwork/chopsticks) built with polkadot-api.

## Key Features

1. **Multiple forks**: Unlike chopsticks which has one single head, forklift supports multiple concurrent forks
2. **polkadot-api native**: Built entirely on polkadot-api instead of polkadot-js
3. **smoldot runtime execution**: All runtime calls execute locally via smoldot, not on the remote node
4. **New JSON-RPC spec upstream**: Reads the remote node through the new archive RPC methods; the only legacy RPC it consumes is `state_getKeysPaged`, used when the remote supports it because the archive spec can't page through keys. The legacy dialect (`chain_*`, `state_*`, `author_*`, `system_*`) is served to clients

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
- `wsSource.getStorageBatch` sends one single-key `archive_v1_storage` request per key, 64 at a time, keeping the order of `keys`: some archive nodes (Bittensor) never finish a storage request that asks for several keys
- Returns `Uint8Array` not hex strings — binary-first
- `destroy()` disconnects the underlying client
- No `getCode()` — runtime code is just storage at key `:code` (`0x3a636f6465`)
- No `call()` — runtime calls happen locally via smoldot

**Source types:**

- `createRemoteSource(url, { atBlock? })` — connects to a polkadot-sdk node via WebSocket; `atBlock` can be a block number or hex hash
- `createGenesisSource()` — creates chain from scratch with provided storage (TODO)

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

- `createChain(source)` is synchronous — returns chain immediately, initial block loads lazily
- Each block has its own `storageRoot` trie — forks get independent state
- Block also has `body: Uint8Array[]` (extrinsics from source block, then built blocks)
- Storage is **lazy-loaded**: queries check block's trie first, then fall back to source
- The `initialBlock.storageRoot` is mutated as data loads from source
- Newer blocks check both their own trie AND initialBlock's trie (for newly loaded data)
- `setStorage` directly modifies a block's storageRoot (for staging changes); `null` values trigger soft-deletes
- Loading descendants from the source never overwrites values already in `initialBlock.storageRoot`, so `setStorage` changes on the initial block survive
- `getNextKey` walks keys lazily: when the prefix is exhaustive in the block's (or initial block's) trie it answers from the trie; otherwise it merges the next source key (skipping keys soft-deleted in the block, but only up to the block's own next key) with the next key that has a value in the block's trie. A `key` that sorts before `prefix` starts the walk at `prefix` itself
- Source keys come from `getKeysPage`, cached per prefix in pages of `KEYS_PAGE_SIZE` (`src/source-keys.ts`), so walking a page costs one request. When the first page of a walk holds the whole prefix (it starts at or before the prefix and has fewer than `KEYS_PAGE_SIZE` keys), the chain reads the values of those keys and of the prefix itself in one `getStorageBatch`, stores them in the initial block's trie without overwriting loaded keys, and marks the prefix exhaustive, so the rest of the walk and the value reads are local. Sources without it, or whose remote rejects it (`KeysPageUnsupportedError`, logged once), load the whole prefix with `getStorageDescendants` instead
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
  validateTx(block: Block, tx: Uint8Array): Promise<TxValidity>;
  getProvidedTags(block: Block): Promise<Set<HexString>>;
  getTxsForBlock(block: Block): Promise<Uint8Array[]>;
  destroy(): void;
  txAdded$: Observable<void>;
  txEvicted$: Observable<Uint8Array>;
}
```

**Design decisions:**

- Transactions are validated via `TaggedTransactionQueue_validate_transaction` against alive blocks (finalized + its published descendants; a child still being built is picked up from its parent's pool once the chain publishes it)
- Each block maintains its own tx pool (inherited from parent, minus included txs)
- Pruned blocks' tx pools are cleared
- `getTxsForBlock` awaits all pending validations, prunes invalid txs, then topologically sorts by `requires`/`provides` tags, with priority-based ordering within groups
- `txAdded$` emits after a tx is added, allowing forklift to auto-build blocks
- `txEvicted$` emits a tx once it is valid on no alive block and leaves the pool
- `getProvidedTags(block)` waits for the block's pending validations and returns every tag provided by the transactions `getTxsForBlock` would include (a transaction whose `requires` nothing provides is left out)
- `validateTx` runs `TaggedTransactionQueue_validate_transaction` at one block without touching the pool; the legacy `author_*` methods use it to reject invalid extrinsics before `addTx`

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

| Method                           | File                    |
| -------------------------------- | ----------------------- |
| `chainHead_v1_follow`            | chainHead_v1.ts         |
| `chainHead_v1_unfollow`          | chainHead_v1.ts         |
| `chainHead_v1_header`            | chainHead_v1.ts         |
| `chainHead_v1_body`              | chainHead_v1.ts         |
| `chainHead_v1_storage`           | chainHead_v1.ts         |
| `chainHead_v1_call`              | chainHead_v1.ts         |
| `chainHead_v1_stopOperation`     | chainHead_v1.ts         |
| `chainHead_v1_unpin`             | chainHead_v1.ts         |
| `chainSpec_v1_chainName`         | chainSpec_v1.ts         |
| `chainSpec_v1_genesisHash`       | chainSpec_v1.ts         |
| `chainSpec_v1_properties`        | chainSpec_v1.ts         |
| `transaction_v1_broadcast`       | transaction_v1.ts       |
| `transaction_v1_stop`            | transaction_v1.ts       |
| `dev_newBlock`                   | dev.ts                  |
| `dev_setStorage`                 | dev.ts                  |
| `forklift_xcm_attach_relay`      | forklift_xcm.ts         |
| `forklift_xcm_attach_sibling`    | forklift_xcm.ts         |
| `forklift_xcm_consume_dmp`       | forklift_xcm.ts         |
| `forklift_xcm_push_ump`          | forklift_xcm.ts         |
| `forklift_xcm_push_hrmp`         | forklift_xcm.ts         |
| `forklift_xcm_open_hrmp_channel` | forklift_xcm.ts         |
| `chain_getBlockHash`             | legacy/chain.ts         |
| `chain_getHeader`                | legacy/chain.ts         |
| `chain_getBlock`                 | legacy/chain.ts         |
| `chain_getFinalizedHead`         | legacy/chain.ts         |
| `chain_subscribeAllHeads`        | legacy/subscriptions.ts |
| `chain_subscribeNewHeads`        | legacy/subscriptions.ts |
| `chain_subscribeFinalizedHeads`  | legacy/subscriptions.ts |
| `state_getStorage`               | legacy/state.ts         |
| `state_queryStorageAt`           | legacy/state.ts         |
| `state_getKeysPaged`             | legacy/state.ts         |
| `state_call`                     | legacy/state.ts         |
| `state_getRuntimeVersion`        | legacy/state.ts         |
| `state_getMetadata`              | legacy/state.ts         |
| `state_subscribeStorage`         | legacy/subscriptions.ts |
| `state_subscribeRuntimeVersion`  | legacy/subscriptions.ts |
| `author_submitExtrinsic`         | legacy/author.ts        |
| `author_submitAndWatchExtrinsic` | legacy/subscriptions.ts |
| `system_chain`                   | legacy/system.ts        |
| `system_name`                    | legacy/system.ts        |
| `system_properties`              | legacy/system.ts        |
| `system_health`                  | legacy/system.ts        |
| `system_accountNextIndex`        | legacy/system.ts        |
| `rpc_methods`                    | serve.ts (inline)       |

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

### Legacy RPC (`src/rpc/legacy/`)

The pre-spec dialect that polkadot-js style clients (e.g. the Talisman extension) use. `legacyMethods` in `legacy/index.ts` is spread into the server's method map.

- `block.ts` — `readBlock(ctx, hash?)` returns a `BlockReader` (`header`, `body`, `storage`, `call`, `runtimeVersion`) for the best block when `hash` is omitted. Forked blocks read from the chain and run calls in the executor; blocks older than the fork are read from `source.archive`, the same fallback as `archive_v1.ts`
- `chain_getBlockHash` takes a height as a non-negative integer or a hex string with or without `0x` (a node reads `"10"` as 16), or a list of them (answered from one best-block snapshot); any other height is `-32602`
- `chain_getHeader` and `chain_getBlock` return `null` for a block that neither the fork nor the remote node knows (`BlockHashNotFoundError` from the archive); other remote failures stay errors, and `state_*` methods report an unknown block as an error
- Headers are JSON `{ parentHash, number: "0x…", stateRoot, extrinsicsRoot, digest: { logs } }`, each log the SCALE-encoded digest item, so re-encoding the JSON gives the block hash
- `state_getRuntimeVersion` returns text `specName`/`implName` (forked blocks decode the executor's hex names; older blocks decode the remote `Core_version` by its Core API version, defaulting `transactionVersion` to 1 below Core v3 and `stateVersion` to 0 below Core v4) and adds `systemVersion`, matching a real node
- Storage keys from clients are validated (non-hex → `-32602`), lowercased and left-padded to an even length (`0x123` → `0x0123`, as a real node does) before any lookup, so a differently written key never reaches the chain's storage cache; duplicates are read once in first-seen order, and `state_queryStorageAt` with no keys returns `[]`
- `state_getKeysPaged [prefix, count, startKey?, hash?]` lists keys in ascending order by walking `chain.getNextKey` at a block resolved once (omitted → best). `prefix` and `startKey` go through the storage-key normaliser; a `null` or `0x` prefix lists every key. `count` must be a non-negative integer (`-32602`) of at most 1000 (`4002 count exceeds maximum value. value: N, max: 1000`, never capped silently). An explicit `startKey` is excluded even when no value is stored at it; with no `startKey`, or one before the prefix, the prefix key itself is listed when it holds a value; a `startKey` past the prefix range gives `[]`. Only blocks of the fork are listed: a block older than the fork is a `4003` error, not a remote read
- `method.ts` — `legacyMethod(handler, failureCode?)` reads positional params and turns a thrown `RpcError` into a JSON-RPC error; anything else becomes `failureCode` (`-32603` by default, `4003` for `state_*` runtime and remote failures, like a real node's client error). Bad params stay `-32602`
- `subscriptions.ts` — one table maps each subscribe method to its notification method, unsubscribe method and update stream. Unsubscribe methods: `chain_unsubscribeAllHeads`, `chain_unsubscribeNewHeads`, `chain_unsubscribeFinalizedHeads`, `state_unsubscribeStorage`, `state_unsubscribeRuntimeVersion`, `author_unwatchExtrinsic`. Subscriptions live in `con.context.legacy_subs`, end on `disconnect$`, and an unsubscribe only matches its own kind (`true`/`false` like a real node)
  - `chain_allHead`: current best, then every new block; `chain_newHead`: current best, then each best change; `chain_finalizedHead`: current finalized, then each finalized change (blocks finalized together with a descendant are skipped, like a real node)
  - `state_storage`: a snapshot of all keys at best, then only the keys whose value changed on each new best; a best block whose storage read fails is logged and skipped, and the next one is diffed against the last snapshot sent
  - `state_runtimeVersion`: current runtime, then each runtime change (compared by value)
  - `author_extrinsicUpdate`: `"ready"` once the pool holds the transaction (also for a transaction still waiting on another one; forklift never sends `"future"`), `{ inBlock }`, `{ retracted }` when the block that included it is pruned (every retraction of one finality update comes before `"invalid"`), `{ finalized }` (then the subscription ends), or `"invalid"` (then the subscription ends) once the pool evicts the transaction and no live block includes it
- `author_submitExtrinsic` and `author_submitAndWatchExtrinsic` reject anything but whole hex bytes with `-32602`, then validate at best and fail without pooling: `1010 Invalid Transaction` for an invalid transaction, `1011 Unknown Transaction Validity` for an unknown validity, with `data` as a node writes it: the SDK's text for an invalid reason (`Stale` → `Transaction is outdated`), `Custom error: N` for an invalid custom code, and the variant name for an unknown reason (`CannotLookup`, `Custom(N)`)
- `system_accountNextIndex` starts from the on-chain `AccountNonceApi_account_nonce` at best and advances while the best block's ready transactions provide the tag `account ++ encode(nonce)` (the tag `CheckNonce` provides), so pooled transactions are counted like on a real node
- Not implemented: `state_getKeys`, `system_version`, and `state_getKeysPaged` at blocks older than the fork

### chainSpec_v1 RPC (`src/rpc/chainSpec_v1.ts`)

Delegates to `source.getChainSpecData()` for chain name, genesis hash, and properties.

### CLI (`cli.ts`)

Entry point for the `forklift` command. Built with `commander`.

```
forklift <url> [options]
```

| Option                | Description                       | Default          |
| --------------------- | --------------------------------- | ---------------- |
| `-b, --block <block>` | Block number or hash to fork from | latest finalized |
| `-p, --port <port>`   | Port to listen on                 | `3000`           |

- Block option: numeric strings are parsed as block numbers, anything else treated as a hex hash
- Starts a `createWsServer` on the given port and logs the listening address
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
- [x] `Storage` trie implementation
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
- [x] Legacy `chain_*`, `state_*`, `author_*`, `system_*` methods and subscriptions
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
