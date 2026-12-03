import type { Logger } from "pino";
import { wsSource } from "../src";
import { cachedSource } from "../src/cached-source";
import { prefetchedSource } from "../src/prefetched-source";

export const remoteSource = (
  endpoint: string | string[],
  options: {
    block?: number | string;
    cache?: string;
    prefetch?: string;
    logger: Logger;
  }
) => {
  const { block, cache, prefetch, logger } = options;
  const remote = wsSource(endpoint, { atBlock: block, logger });
  const cached = cache ? cachedSource(remote, { dir: cache, logger }) : remote;
  return prefetch
    ? prefetchedSource(cached, { file: prefetch, logger })
    : cached;
};
