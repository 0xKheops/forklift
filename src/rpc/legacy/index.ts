import type { RpcMethod } from "../rpc_utils";
import {
  chain_getBlock,
  chain_getBlockHash,
  chain_getFinalizedHead,
  chain_getHeader,
} from "./chain";
import {
  state_call,
  state_getMetadata,
  state_getRuntimeVersion,
  state_getStorage,
  state_queryStorageAt,
} from "./state";
import {
  system_accountNextIndex,
  system_chain,
  system_health,
  system_name,
  system_properties,
} from "./system";

export const legacyMethods: Record<string, RpcMethod> = {
  chain_getBlock,
  chain_getBlockHash,
  chain_getFinalizedHead,
  chain_getHeader,
  state_call,
  state_getMetadata,
  state_getRuntimeVersion,
  state_getStorage,
  state_queryStorageAt,
  system_accountNextIndex,
  system_chain,
  system_health,
  system_name,
  system_properties,
};
