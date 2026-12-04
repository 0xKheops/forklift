# forklift

A tool for forking live Substrate/Polkadot-SDK chains locally, built natively on [polkadot-api](https://github.com/polkadot-api/polkadot-api).

Forklift is inspired by [@acala-network/chopsticks](https://github.com/AcalaNetwork/chopsticks), but it was built primarily for testing workflows that need multiple live branches of the chain, making it possible to simulate forks, reorgs, and pruned branches.

## Features

- Multiple live branches of the chain, including competing forks, reorgs, and pruned branches
- Immutable merkle-trie-backed storage with structural sharing between blocks
- Relay / parachain wiring helpers for local XCM testing
- Native `polkadot-api` implementation without `polkadot-js`
- Based on the new chainHead_v1 / archive_v1 JSON-RPC methods
- YAML-based CLI config for single-chain and multi-chain setups

## Installation

```sh
pnpm i @polkadot-api/forklift
```

Then run:

```sh
pnpm forklift --help
```

## CLI

Forklift can be started in two ways:

1. Directly from a remote endpoint
2. From a YAML config file

### Direct mode

```sh
forklift <url> [options]
```

Arguments:

| Argument | Description                       |
| -------- | --------------------------------- |
| `url`    | WebSocket URL of the node to fork |

Options:

| Option                    | Description                                                   | Default          |
| ------------------------- | ------------------------------------------------------------- | ---------------- |
| `-b, --block <block>`     | Block number or block hash to fork from                       | latest finalized |
| `-p, --port <port>`       | Preferred local WebSocket port                                | `3000`           |
| `-c, --config <file>`     | Load a YAML config instead of using direct mode               |                  |
| `--cache <dir>`           | Keep remote reads in `<dir>` across restarts                  | no cache         |
| `--prefetch <file>`       | Prefetch the reads listed in `<file>` at startup              | no prefetch      |
| `-l, --log-level <level>` | Log level: `trace`, `debug`, `info`, `warn`, `error`, `fatal` | `info`           |

Examples:

```sh
# Fork the latest finalized block
forklift wss://rpc.polkadot.io

# Fork a specific block number
forklift wss://rpc.polkadot.io --block 22000000

# Fork a specific block hash
forklift wss://rpc.polkadot.io --block 0xabc123...

# Prefer a specific local port
forklift wss://rpc.polkadot.io --port 9000
```

The forklift CLI exposes a JSON-RPC WebSocket endpoint. In direct mode that is typically:

```txt
ws://localhost:3000
```

If the requested port is already in use, forklift will try the next free port.

## YAML Config

For anything beyond a single fork, the YAML config is the intended interface.

```sh
forklift --config forklift.yml
```

The config supports either:

- a single chain at the root level
- multiple named chains under `chains:`

### Single-chain config

```yaml
endpoint: wss://rpc.polkadot.io
block: 22000000
port: 3000
options:
  buildBlockMode:
    timer: 100
  finalizeMode:
    timer: 2000
storage:
  - key: "0x1234567890"
    value: null
```

### Multi-chain config

```yaml
chains:
  relay:
    endpoint: wss://rpc.polkadot.io
    port: 3000

  assetHub:
    endpoint: wss://polkadot-asset-hub-rpc.polkadot.io
    port: 3001
    parachainOf: relay

  bridgeHub:
    endpoint: wss://polkadot-bridge-hub-rpc.polkadot.io
    port: 3002
    parachainOf: relay
```

In multi-chain mode:

- each entry under `chains:` starts its own local fork
- `parachainOf: <name>` declares that a chain should be attached to another local chain as its relay
- chains that share the same relay are also attached to each other as siblings

That makes the config suitable for relay/parachain and parachain/parachain XCM testing setups.

## Config Fields

Each chain config supports the following fields:

| Field           | Type                 | Description                                         |
| --------------- | -------------------- | --------------------------------------------------- |
| `endpoint`      | `string \| string[]` | Remote WebSocket endpoint or endpoints to fork from |
| `block`         | `number \| string`   | Optional block number or block hash to fork from    |
| `port`          | `number`             | Preferred local WebSocket port                      |
| `cache`         | `string`             | Directory that keeps remote reads across restarts   |
| `prefetch`      | `string`             | File listing the reads to prefetch at startup       |
| `parachainOf`   | `string`             | Name of the relay chain in a multi-chain config     |
| `options`       | `object`             | Forklift runtime options                            |
| `storage`       | `array`              | Storage overrides applied after startup             |
| `preloadBlocks` | `boolean`            | Preload blocks for faster block creation            |

### `options`

`options` maps closely to the programmatic `ForkliftOptions`.

```yaml
options:
  disableOnIdle: false
  processQueuedMessages: true
  buildBlockMode:
    timer: 100
  finalizeMode:
    timer: 2000
  mockSignatureHost: true
```

Supported values:

- `disableOnIdle: boolean`
  Disables `on_idle` hooks during block production. Some runtimes might perform actions that take a long time as they perform multiple serial storage queries. Setting this option to `true` disables that hook, which can increase the speed blocks can be produced.

- `processQueuedMessages: boolean`
  Builds a follow-up block when an inbound DMP or HRMP message is left pending in `MessageQueue`. Defaults to `true`.

- `buildBlockMode`
  Controls when new blocks are built after transactions arrive.

  Manual mode:

  ```yaml
  buildBlockMode: manual
  ```

  Timer mode:

  ```yaml
  buildBlockMode:
    timer: 100
  ```

- `finalizeMode`
  Controls when built blocks are finalized.

  Manual mode:

  ```yaml
  finalizeMode: manual
  ```

  Timer mode:

  ```yaml
  finalizeMode:
    timer: 2000
  ```

- `mockSignatureHost`
  Sets up a flag to accept extrinsics with invalid proofs.

Notes:

- `manual` means forklift only starts block production when you explicitly drive it; when `processQueuedMessages` is enabled, processing an inbound message can produce one follow-up block
- `{ timer: 0 }` is allowed and means immediate scheduling
- if `port` is omitted, forklift will choose a free port automatically

### Preload blocks

Setting up `preloadBlocks` will make the CLI create new blocks in the background from every new tip of the forklift instance.

Creating a block can be a slow operation because the runtime asks for storage values one-by-one, which adds round-trip latency to the source that can add up to dozens of seconds.

`preloadBlocks` spins up a new fork in the background that doesn't affect the main one and simulates creating a new block as soon as any new tip is added to the original instance. This causes the storage entries that are likely to be requested on the next block to be loaded, greatly improving performance.

It comes with the tradeoff that creating a block is resource-intensive, even when running in the background.

### Cache

Every storage read that misses the local state goes to the remote node. On a big chain, a cold fork can spend minutes on one runtime call and much longer on the first block. Setting `cache` (or `--cache <dir>`) writes each remote read to disk and serves it from there on the next start.

```yaml
endpoint: wss://rpc.polkadot.io
block: 22000000
cache: .forklift-cache
```

- reads are stored in one file per block hash, `<dir>/<blockHash>.ndjson`, so pin `block`: an unpinned fork starts a new file each time the finalized block moves
- `--cache` only applies to direct mode; with `--config`, set `cache:` in the config file (forklift warns and ignores `--cache`)
- several chains can share one directory
- the files only grow; delete the directory to start over
- a cache directory that can't be written still serves the reads it holds; forklift warns and sends the rest to the remote node
- in CI, persist the directory between runs. With `actions/cache`, a saved key is never overwritten, so put the block and the run id in the key and restore with a `restore-keys` prefix that names the block; reads added by a run are then saved for the next one

### Live forks

A fork of the latest finalized block starts at a new block on every run, so the cache, which keeps one file per block, can't serve it. Setting `prefetch` (or `--prefetch <file>`) keeps a list of the storage keys earlier runs read, keys only. At startup forklift reads every listed key at the fork's block in bulk: values with `state_queryStorageAt`, 200 keys per request, and key pages with `state_getKeysPaged`, 16 requests at a time.

```sh
forklift wss://rpc.talisman.xyz/bittensor --prefetch .forklift-reads.ndjson
```

```yaml
endpoint: wss://rpc.talisman.xyz/bittensor
prefetch: .forklift-reads.ndjson
```

- the first run builds the list: reads that miss it go to the remote node and are added to it, so the next run prefetches them
- a read of a listed key waits for the prefetch; other reads go to the remote node right away
- the list only grows; delete it to start over. In CI, persist the file between runs like a cache, and let one fork write it at a time
- `--prefetch` only applies to direct mode; with `--config`, set `prefetch:` in the config file
- the remote can be a pruned node, one without the `archive_v1_*` methods. A pruned node discards the state of blocks older than its pruning window, 256 blocks on a default Substrate node (about 50 minutes on Bittensor), and forklift reads the fork's block for the whole run, so keep each run inside that window. Past it, reads fail with "State already discarded"
- key pages (`state_getKeysPaged`), bulk reads (`state_queryStorageAt`) and, on a pruned node, single reads (`state_getStorage`) are retried for about a minute when the remote rate limits them, waiting as long as the remote asks when `retry_after_ms` is a non-negative number, or else 0.5 s doubling, never more than 8 s. Single reads from an archive node (`archive_v1_storage`) aren't retried

Measured on Bittensor at the latest finalized block with `wss://rpc.talisman.xyz/bittensor`, a pruned node. "Ready" runs from process start until the prefetch finished. "Stake probe" is the point call and the stake listing described in [Forking Bittensor](#forking-bittensor). "First block" is one `dev_newBlock`, made before the probe. Each prefetched run used the list a cold run left (7,805 reads).

| Run           | Ready | Stake probe | First block | Remote requests |
| ------------- | ----- | ----------- | ----------- | --------------- |
| Cold, no list |       | 433 s       | 440 s       | 11,974          |
| Prefetched    | 7.2 s | 1.8 s       | 156 s       | 744             |

The prefetch itself takes about 5 s: 39 bulk value requests and 90 key pages. The stake probe took 1.7 to 1.8 s in four prefetched runs.

The first block still reads keys no earlier run read, because each Bittensor block works on other accounts and subnets. The runtime reads them one at a time, about 0.27 s each, and most of them fall in a few large maps: the basket flush reads one hotkey on every subnet in `AlphaV2`, `TotalHotkeyAlpha`, `TotalHotkeySharesV2` and `AlphaSharePoolEpoch`, and an epoch reads every UID of one subnet in `Keys`, `Bonds` and `BlockAtRegistration`. So forklift loads sub-maps: on the second read into the entries of a map that share every key part but the last (`AlphaV2(hotkey, coldkey, *)`, `Bonds(netuid, *)`), it lists them with key pages and reads their values in bulk, 200 per request, and later reads into them are local. The key layout comes from the fork block's metadata. Sub-maps of 10,000 keys or more stay on single reads.

Three blocks in a row, each one `dev_newBlock`, on a prefetched fork of block 9643185 (no epoch in its next three blocks) with the same read list; before sub-map loading, and with it run alone. A wave is a run of overlapping remote requests, so the waves count how many requests the block waited on one after another.

| Block | Before: time | Requests | Waves | Sub-maps: time | Requests | Waves |
| ----- | ------------ | -------- | ----- | -------------- | -------- | ----- |
| 1     | 175 s        | 1,449    | 561   | 18 s           | 907      | 39    |
| 2     | 162 s        | 573      | 564   | 10.9 s         | 44       | 28    |
| 3     | 186 s        | 658      | 650   | 9.7 s          | 38       | 19    |

Two more runs with sub-maps at that block took 23 to 25 s, 14 to 15 s and 12 to 13 s: the first ran next to the run before sub-map loading on the same node, the second switched epochs off. Block 1 changed the same 2,933 keys to the same values with and without sub-map loading.

Sub-map loading doesn't make a block that runs a subnet epoch fast. On a fork of block 9643298, whose first block runs epochs, that block took 540 s with sub-map loading (3,506 requests, 1,894 waves): the epoch touches hundreds of sub-maps, and the first two reads into each still wait on the remote. That block listed 503 key pages and read 23,065 values in bulk. When the tests don't need epochs, switch them off with storage overrides, `LastEpochBlock(n) = 10^12`, `BlocksSinceLastStep(n) = 0` and `PendingEpochAt(n) = 0` for every netuid: the same fork then built its three blocks in 8.1 s, 4.4 s and 8.6 s. [`config.bittensor-live.yaml`](config.bittensor-live.yaml) sets this up for a live fork: the pruned node, a read list and the overrides for every subnet that exists at the time of writing. Each run adds the keys it read to the list.

This node rate limits a connection to about 1,200 requests a minute. A cold run goes past it and slows down on retries; a prefetched run stays under it.

## Forking Bittensor

Bittensor's storage maps are large and every remote read takes about 0.3 s, so a cold fork is slow. Pin a block and use a cache so you pay that cost once.

- Use the archive endpoint `wss://archive.chain.opentensor.ai:443`. The public entrypoint (`entrypoint-finney.opentensor.ai`) rejects the archive methods forklift relies on.
- Pin the block with `-b` / `block:`. Starting from the latest finalized block can fail because the archive node lags behind the finalized height, and the cache is only valid for one block.
- To fork the latest finalized block on every run instead, use a read list: see [Live forks](#live-forks).

```sh
forklift wss://archive.chain.opentensor.ai:443 -b 9639300 --cache .forklift-cache
```

Or with a config, [`config.bittensor.yaml`](./config.bittensor.yaml):

```yaml
endpoint: wss://archive.chain.opentensor.ai:443
block: 9_639_300
cache: .forklift-cache
```

Measured at block 9639300. "Stake listing" times one call that lists the stakes of one coldkey (`StakeInfoRuntimeApi_get_stake_info_for_coldkey`). The probe makes a point call (`get_stake_info_for_hotkey_coldkey_netuid`) on the same fork first; the remote requests count both calls, and the whole probe takes 440 s cold and 3.4 s warm. "First block" is one `dev_newBlock`. Each cold run starts a fresh forklift with no cache; warm runs restart forklift on a cache directory that one cold run of both probes filled.

| Run                 | Remote requests | Time    |
| ------------------- | --------------- | ------- |
| Stake listing, cold | 1,501           | 431 s   |
| Stake listing, warm | 4               | 0.46 s  |
| First block, cold   | 6,297           | 5.7 min |
| First block, warm   | 4               | 4.6 s   |

A cold run spends most of its time waiting on one remote read at a time. The first read into a storage item with fewer than 1,000 keys returns with its own read, about 0.3 s, while the whole item loads in the background, 64 values at a time, so most of the first block's reads overlap. Reads into larger maps go one by one until the second read into a sub-map, which loads the whole sub-map (see [Live forks](#live-forks)); the cold measurements above predate sub-map loading.

Listing the entries of a storage item with fewer than 1,000 keys also goes through key pages: listing `SubtensorModule.Tempo` (133 keys) on a cold fork takes 1.2 s. Listings of items with 1,000 keys or more still use the archive descendants request, which can stall on the Bittensor archive node.

The warm requests are the method list (`rpc_methods`) and the block lookup (hash by height, header, body). After one cold run of both probes the cache file held 7,781 records in 11.8 MB.

## Storage Overrides

The `storage` section is applied after the local server has started and the initial block is available.

Forklift supports two storage override forms.

### Raw form

Use raw SCALE-encoded keys and values directly:

```yaml
storage:
  - key: 0x1234...
    value: 0xabcd...
  - key: 0x5678...
    value: null
```

Use `null` to delete or clear a storage entry.

### Decoded form

Use pallet / storage names and let the CLI encode the key and value from metadata:

```yaml
storage:
  - pallet: System
    entry: Account
    key:
      - 5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY
    value:
      providers: 1
      consumers: 0
      sufficients: 0
      data:
        free: 100_0_000_000_000n
        reserved: 0n
        frozen: 0n
        flags: 170141183460469231731687303715884105728n
```

Notes:

- `key` must be an array in decoded form, even if the storage entry takes a single key
- big integers can be written as strings ending in `n`, for example `1000000000000n`
- underscores are accepted in numeric strings for readability
- if a storage item, key, or value cannot be encoded against the chain metadata, forklift logs the error and skips that override

## Programmatic API

You can also create a chain from code:

```ts
import { forklift, wsSource } from "@polkadot-api/forklift";
import pino from "pino";
import { Enum } from "polkadot-api";

const logger = pino({ level: "debug" }); // Optional, to customize the logger.
const polkadot = forklift(
  wsSource("wss://rpc.polkadot.io", {
    atBlock: 22000000,
    logger,
  }),
  {
    buildBlockMode: Enum("timer", 100),
    finalizeMode: Enum("timer", 2000),
    disableOnIdle: false,
    logger,
  }
);
```

The forklift instance then has a property `serve` which is a `JsonRpcProvider` - This is [an unopinionated](https://papi.how/providers/enhancers#enhancers) interface that serves JSON-RPC connections, and can be plugged directly into polkadot-api:

```ts
import { forklift } from "@polkadot-api/forklift";
import { createClient } from "polkadot-api";

const polkadot = forklift(/* … */);
const client = createClient(polkadot.serve);
```

Or, given it's a simple interface, it's simple to expose that to a WS. For instance, using bun:

```ts
import { forklift } from "@polkadot-api/forklift";
const polkadot = forklift(/* … */);

Bun.serve({
  fetch(req, server) {
    // Al WS connections start with a HTTP request, we tell bun to upgrade the connection to a WS
    const success = server.upgrade(req, { data: {} });
    if (success) {
      return undefined;
    }

    // handle HTTP request normally
    return new Response("Nothing to see here, move along");
  },
  websocket: {
    data: {} as any,
    open(ws) {
      // When the WS opens we call the JsonRpcProvider to open a connection, and wire up incoming messages from forklift to send them out to the WS
      ws.data.connection = forklift.serve((msg) =>
        ws.send(JSON.stringify(msg))
      );
    },
    close(ws) {
      // When it closes we just close the connection
      ws.data.connection.disconnect();
    },
    async message(ws, message) {
      // When we receive a message we just pass it down to forklift
      ws.data.connection.send(JSON.parse(message as string));
    },
  },
});
```

The supplied Pino logger receives all logs produced by that Forklift instance.
When omitted, Forklift creates a default logger for the instance.

### `Forklift` interface

```ts
interface Forklift {
  serve: JsonRpcProvider;

  newBlock(opts?: Partial<NewBlockOptions>): Promise<HexString>;
  changeBest(hash: HexString): Promise<void>;
  changeFinalized(hash: HexString): Promise<void>;
  setStorage(
    hash: HexString,
    changes: Record<string, Uint8Array>
  ): Promise<void>;
  getStorageDiff(
    hash: HexString,
    baseHash?: HexString
  ): Promise<
    Record<string, { value: Uint8Array | null; prev?: Uint8Array | null }>
  >;
  changeOptions(opts: Partial<ForkliftOptions>): void;
  destroy(): void;
}
```

### Block production modes

`buildBlockMode` controls when new blocks are produced:

- `Enum("manual")`: only explicit `newBlock()` calls produce blocks
- `Enum("timer", ms)`: automatically produce a block after a transaction arrives

`finalizeMode` controls when blocks are finalized:

- `Enum("manual")`: only explicit `changeFinalized()` calls finalize blocks
- `Enum("timer", ms)`: automatically finalize a block after it is built

### Producing forks

Pass a `parent` hash to branch from any existing block:

```ts
const base = await f.newBlock();

const forkA = await f.newBlock({ parent: base, type: "fork" });
const forkB = await f.newBlock({ parent: base, type: "fork" });
```

### Storage overrides from code

```ts
await f.setStorage(hash, {
  "0x...key": new Uint8Array([...value]),
});

const diff = await f.getStorageDiff(hash);
```

## JSON-RPC Surface

Forklift serves a WebSocket JSON-RPC endpoint and currently includes methods in these groups:

- `archive_v1_*`
- `chainHead_v1_*`
- `chainSpec_v1_*`
- `transaction_v1_*`
- `dev_*`
- `forklift_xcm_*`

## Acknowledgements

Forklift is heavily inspired by [@acala-network/chopsticks](https://github.com/AcalaNetwork/chopsticks) and reuses its WASM executor package, [`@acala-network/chopsticks-executor`](https://github.com/AcalaNetwork/chopsticks), for local runtime execution.
