import type { JsonRpcRequest } from "@polkadot-api/substrate-client";
import {
  errorResponse,
  respond,
  type RpcMethod,
  type ServerContext,
} from "../rpc_utils";

export class RpcError extends Error {
  constructor(readonly code: number, message: string, readonly data?: string) {
    super(message);
  }
}

export const positionalParams = <P extends unknown[]>(req: JsonRpcRequest) =>
  (Array.isArray(req.params) ? req.params : []) as Partial<P>;

export const toErrorResponse = (
  req: JsonRpcRequest,
  error: unknown,
  failureCode = -32603
) =>
  errorResponse(
    req,
    error instanceof RpcError
      ? { code: error.code, message: error.message, data: error.data }
      : {
          code: failureCode,
          message: error instanceof Error ? error.message : String(error),
        }
  );

export const legacyMethod =
  <P extends unknown[]>(
    handler: (params: Partial<P>, ctx: ServerContext) => Promise<unknown>,
    failureCode?: number
  ): RpcMethod =>
  async (con, req, ctx) => {
    try {
      con.send(respond(req, await handler(positionalParams<P>(req), ctx)));
    } catch (error) {
      con.send(toErrorResponse(req, error, failureCode));
    }
  };
