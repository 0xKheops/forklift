import type { RpcMethod } from "../rpc_utils";
import { author_submitExtrinsic } from "./author";
import {
  chain_getBlock,
  chain_getBlockHash,
  chain_getFinalizedHead,
  chain_getHeader,
} from "./chain";
import {
  state_call,
  state_getKeysPaged,
  state_getMetadata,
  state_getRuntimeVersion,
  state_getStorage,
  state_queryStorageAt,
} from "./state";
import { legacySubscriptionMethods } from "./subscriptions";
import {
  system_accountNextIndex,
  system_chain,
  system_health,
  system_name,
  system_properties,
} from "./system";

export const legacyMethods: Record<string, RpcMethod> = {
  author_submitExtrinsic,
  chain_getBlock,
  chain_getBlockHash,
  chain_getFinalizedHead,
  chain_getHeader,
  state_call,
  state_getKeysPaged,
  state_getMetadata,
  state_getRuntimeVersion,
  state_getStorage,
  state_queryStorageAt,
  system_accountNextIndex,
  system_chain,
  system_health,
  system_name,
  system_properties,
  ...legacySubscriptionMethods,
};
