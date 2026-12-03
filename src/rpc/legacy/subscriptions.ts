import { Subscription, takeUntil, type Observable } from "rxjs";
import {
  getUuid,
  respond,
  type RpcMethod,
  type ServerContext,
} from "../rpc_utils";
import { extrinsicUpdates$ } from "./author";
import { allHeads$, finalizedHeads$, newHeads$ } from "./chain";
import { positionalParams, toErrorResponse } from "./method";
import { runtimeVersion$, storage$ } from "./state";

type LegacySubscription = {
  notification: string;
  unsubscribe: string;
  open: (
    params: any,
    ctx: ServerContext
  ) => Observable<unknown> | Promise<Observable<unknown>>;
};

const legacySubscriptions: Record<string, LegacySubscription> = {
  chain_subscribeAllHeads: {
    notification: "chain_allHead",
    unsubscribe: "chain_unsubscribeAllHeads",
    open: allHeads$,
  },
  chain_subscribeNewHeads: {
    notification: "chain_newHead",
    unsubscribe: "chain_unsubscribeNewHeads",
    open: newHeads$,
  },
  chain_subscribeFinalizedHeads: {
    notification: "chain_finalizedHead",
    unsubscribe: "chain_unsubscribeFinalizedHeads",
    open: finalizedHeads$,
  },
  state_subscribeStorage: {
    notification: "state_storage",
    unsubscribe: "state_unsubscribeStorage",
    open: storage$,
  },
  state_subscribeRuntimeVersion: {
    notification: "state_runtimeVersion",
    unsubscribe: "state_unsubscribeRuntimeVersion",
    open: runtimeVersion$,
  },
  author_submitAndWatchExtrinsic: {
    notification: "author_extrinsicUpdate",
    unsubscribe: "author_unwatchExtrinsic",
    open: extrinsicUpdates$,
  },
};

const subscribe =
  (method: string, { notification, open }: LegacySubscription): RpcMethod =>
  async (con, req, ctx) => {
    const log = ctx.chain.logger.child({ module: "legacy-rpc" });
    let updates$: Observable<unknown>;
    try {
      updates$ = await open(positionalParams(req), ctx);
    } catch (error) {
      return con.send(toErrorResponse(req, error));
    }

    const id = getUuid();
    const subscription = new Subscription(() => {
      delete con.context.legacy_subs[id];
    });
    con.context.legacy_subs[id] = { method, subscription };
    con.send(respond(req, id));

    subscription.add(
      updates$.pipe(takeUntil(con.disconnect$)).subscribe({
        next: (result) =>
          con.send({
            jsonrpc: "2.0",
            method: notification,
            params: { subscription: id, result },
          }),
        error: (error) => {
          log.error({ method, error }, "subscription failed");
          subscription.unsubscribe();
        },
        complete: () => subscription.unsubscribe(),
      })
    );
  };

const unsubscribe =
  (method: string): RpcMethod =>
  (con, req) => {
    const [id] = positionalParams<[string]>(req);
    const sub = id == null ? undefined : con.context.legacy_subs[id];
    if (sub?.method !== method) return con.send(respond(req, false));

    sub.subscription.unsubscribe();
    con.send(respond(req, true));
  };

export const legacySubscriptionMethods: Record<string, RpcMethod> =
  Object.fromEntries(
    Object.entries(legacySubscriptions).flatMap(([method, kind]) => [
      [method, subscribe(method, kind)],
      [kind.unsubscribe, unsubscribe(method)],
    ])
  );
