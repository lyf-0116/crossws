import type * as CF from "@cloudflare/workers-types";
import type { DurableObject } from "cloudflare:workers";
import type { AdapterInstance, Adapter } from "../adapter.ts";
import type { CloudflareOptions, CloudflareDurableStub } from "./_options.ts";
import type * as web from "../../types/web.ts";
import { env as cfGlobalEnv } from "cloudflare:workers";
import { flushWebSocket, toBufferLike } from "../utils.ts";
import { adapterUtils, DEFAULT_IDLE_TIMEOUT, getPeers } from "../adapter.ts";
import { AdapterHookable } from "../hooks.ts";
import { Message } from "../message.ts";
import { Peer, type PeerContext } from "../peer.ts";
import { StubRequest } from "../_request.ts";
import { WSError } from "../error.ts";
import type { SyncDriver } from "../sync.ts";

export type { CloudflareOptions } from "./_options.ts";

type ResolveDurableStub = NonNullable<CloudflareOptions["resolveDurableStub"]>;

// Keepalive traffic is only needed after a quiet period. Tracking the last
// application frame (in either direction) avoids injecting empty frames into a
// busy connection while still keeping an idle one alive.
const lastActivity = new WeakMap<object, number>();
const touch = (ws: object) => lastActivity.set(ws, Date.now());
const isIdle = (ws: object, idleMs: number) => {
  const last = lastActivity.get(ws);
  return last === undefined || Date.now() - last >= idleMs;
};

// https://developers.cloudflare.com/durable-objects/examples/websocket-hibernation-server/

const cloudflareAdapter: Adapter<CloudflareDurableAdapter, CloudflareOptions> = (opts = {}) => {
  const hooks = new AdapterHookable(opts);
  const globalPeers = new Map<string, Set<CloudflareDurablePeer | CloudflareFallbackPeer>>();
  const idleTimeoutMs = (opts.idleTimeout ?? DEFAULT_IDLE_TIMEOUT) * 1000;

  // Plain Workers (the fallback path) do not expose WebSocket ping frames, so
  // a keepalive is sent as an empty binary frame when `ping()` is unavailable.
  // A single shared timer keeps this cheap even with thousands of peers.
  const liveFallbackPeers = new Set<CloudflareFallbackPeer>();
  let fallbackHeartbeatTimer: ReturnType<typeof setInterval> | undefined;
  const stopFallbackHeartbeat = () => {
    if (fallbackHeartbeatTimer !== undefined) {
      clearInterval(fallbackHeartbeatTimer);
      fallbackHeartbeatTimer = undefined;
    }
  };
  const startFallbackHeartbeat = () => {
    if (idleTimeoutMs <= 0 || fallbackHeartbeatTimer !== undefined) {
      return;
    }
    fallbackHeartbeatTimer = setInterval(() => {
      for (const peer of liveFallbackPeers) {
        if (isIdle(peer._socket, idleTimeoutMs)) {
          peer._sendHeartbeat();
        }
      }
    }, idleTimeoutMs);
    // Node-like runtimes should not be kept alive by the keepalive alone.
    fallbackHeartbeatTimer.unref?.();
  };

  const resolveDurableStub: ResolveDurableStub =
    opts.resolveDurableStub ||
    ((_req, env: any, _context): CloudflareDurableStub | undefined => {
      const bindingName = opts.bindingName || "$DurableObject";
      const binding = (env || cfGlobalEnv)[bindingName] as CF.DurableObjectNamespace;
      if (binding) {
        const instanceId = binding.idFromName(opts.instanceName || "crossws");
        return binding.get(instanceId);
      }
    });

  const baseUtils = adapterUtils(globalPeers, opts);
  const { publish: durablePublish, ...utils } = baseUtils;

  const durableStorage = (obj: DurableObject): DurableObject["ctx"]["storage"] | undefined =>
    (obj as DurableObjectPub).ctx?.storage;

  const scheduleDurableHeartbeat = (obj: DurableObject) => {
    if (idleTimeoutMs <= 0) {
      return;
    }
    const storage = durableStorage(obj);
    const target = Date.now() + idleTimeoutMs;
    const apply = (current: number | null | undefined) => {
      // Never postpone an alarm that is already due sooner: new connections
      // must not starve an older idle peer of its keepalive.
      if (current == null || current > target) {
        try {
          storage?.setAlarm?.(target);
        } catch {
          // Storage may be unavailable while the object is shutting down.
        }
      }
    };
    try {
      const current = storage?.getAlarm?.();
      if (current && typeof (current as PromiseLike<number | null>).then === "function") {
        Promise.resolve(current)
          .then(apply)
          .catch(() => apply(undefined));
      } else {
        apply(current as number | null | undefined);
      }
    } catch {
      apply(undefined);
    }
  };

  const clearDurableHeartbeat = (obj: DurableObject) => {
    try {
      durableStorage(obj)?.deleteAlarm?.();
    } catch {
      // ignore
    }
  };

  const runDurableHeartbeat = async (obj: DurableObject) => {
    const websockets = (obj as DurableObjectPub).ctx?.getWebSockets?.() || [];
    for (const ws of websockets) {
      if (isIdle(ws as object, idleTimeoutMs)) {
        sendKeepalive(ws as AugmentedWebSocket);
      }
    }
    if (websockets.length > 0) {
      scheduleDurableHeartbeat(obj);
    } else {
      clearDurableHeartbeat(obj);
    }
  };

  return {
    ...utils,
    handleUpgrade: async (request, cfEnv, cfCtx) => {
      // Upgrade request with Durable Object binding
      const stub = await resolveDurableStub(request as Request, cfEnv, cfCtx);
      if (stub) {
        return stub.fetch(request) as Promise<Response>;
      }

      // [Fallback] Upgrade request in same Worker
      const { upgradeHeaders, endResponse, context, namespace } = await hooks.upgrade(
        request as unknown as Request,
      );
      if (endResponse) {
        return endResponse as unknown as Response;
      }
      const peers = getPeers(globalPeers, namespace) as Set<CloudflareFallbackPeer>;
      const pair = new WebSocketPair() as unknown as [CF.WebSocket, CF.WebSocket];
      const client = pair[0];
      const server = pair[1];
      const peer = new CloudflareFallbackPeer({
        ws: client,
        peers,
        wsServer: server,
        request: request as unknown as Request,
        cfEnv,
        cfCtx,
        context,
        namespace,
      });
      peers.add(peer);
      liveFallbackPeers.add(peer);
      startFallbackHeartbeat();
      server.accept();
      hooks.callHook("open", peer);

      // Keep the Worker invocation alive for as long as the socket is open.
      // Without this a serverless isolate may be suspended once the upgrade
      // response is returned, so timers (including the keepalive above) stop
      // running and an intermediary reaps the idle connection.
      let settleClosed!: () => void;
      const closed = new Promise<void>((resolve) => (settleClosed = resolve));
      try {
        cfCtx?.waitUntil?.(closed);
      } catch {
        // Some local/minimal runtimes expose `waitUntil` but reject foreign
        // promises; keepalive timers still work while the invocation is alive.
      }

      function onMessage(event: any) {
        touch(server);
        hooks.callHook(
          "message",
          peer,
          new Message(event.data, peer, event as unknown as MessageEvent),
        );
      }
      function cleanup(keepClose = false) {
        liveFallbackPeers.delete(peer);
        if (liveFallbackPeers.size === 0) {
          stopFallbackHeartbeat();
        }
        server.removeEventListener("message", onMessage);
        server.removeEventListener("error", onError);
        if (!keepClose) {
          server.removeEventListener("close", onClose);
        }
      }
      function onError(event: any) {
        // Keep the close listener: Workers normally emits `close` after an
        // error, and that event is what carries the real code/reason.
        cleanup(true);
        peers.delete(peer);
        settleClosed();
        hooks.callHook("error", peer, new WSError((event as { error?: unknown }).error ?? event));
      }
      function onClose(event: any) {
        cleanup();
        peers.delete(peer);
        settleClosed();
        hooks.callHook("close", peer, { code: event.code, reason: event.reason });
        server.close();
      }
      server.addEventListener("message", onMessage);
      server.addEventListener("error", onError);
      server.addEventListener("close", onClose);

      return new Response(null, {
        status: 101,
        webSocket: client as unknown as WebSocket,
        headers: upgradeHeaders,
      }) as unknown as Response;
    },
    handleDurableInit: async (obj, _state, _env) => {
      // Durable Objects hibernate, so a `setInterval` cannot be relied on for
      // keepalive traffic. Install an alarm handler (when the app does not
      // define one) and use storage alarms to wake the object to ping peers.
      const target = obj as DurableObject & { alarm?: () => unknown };
      if (typeof target.alarm !== "function") {
        try {
          target.alarm = () => runDurableHeartbeat(obj);
        } catch {
          // A sealed object cannot be extended; apps can call
          // `handleDurableAlarm` from their own `alarm()` instead.
        }
      }
    },
    handleDurableUpgrade: async (obj, request) => {
      const { upgradeHeaders, endResponse, namespace } = await hooks.upgrade(request as Request);
      if (endResponse) {
        return endResponse;
      }

      const peers = getPeers(globalPeers, namespace);

      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];
      const peer = CloudflareDurablePeer._restore(
        obj,
        server as unknown as CF.WebSocket,
        request,
        namespace,
        baseUtils.sync,
      );
      peers.add(peer);
      (obj as DurableObjectPub).ctx.acceptWebSocket(server);
      scheduleDurableHeartbeat(obj);
      await hooks.callHook("open", peer);

      return new Response(null, {
        status: 101,
        webSocket: client,
        headers: upgradeHeaders,
      });
    },
    handleDurableMessage: async (obj, ws, message) => {
      const peer = CloudflareDurablePeer._restore(
        obj,
        ws as CF.WebSocket,
        undefined,
        undefined,
        baseUtils.sync,
      );
      touch(ws as object);
      await hooks.callHook("message", peer, new Message(message, peer));
    },
    handleDurableClose: async (obj, ws, code, reason, wasClean) => {
      const peer = CloudflareDurablePeer._restore(
        obj,
        ws as CF.WebSocket,
        undefined,
        undefined,
        baseUtils.sync,
      );
      const peers = getPeers(globalPeers, peer.namespace);
      peers.delete(peer);
      CloudflareDurablePeer._forget(ws as AugmentedWebSocket);
      if (wasClean) {
        // Complete the closing handshake from the server side as well. An
        // abnormal 1006 close has no frame to acknowledge.
        try {
          (ws as CF.WebSocket).close(code, reason);
        } catch {
          // already closed
        }
      }
      await hooks.callHook("close", peer, { code, reason });
      const remaining = (obj as DurableObjectPub).ctx?.getWebSockets?.() || [];
      if (remaining.length === 0) {
        clearDurableHeartbeat(obj);
      } else {
        scheduleDurableHeartbeat(obj);
      }
    },
    handleDurableAlarm: async (obj, _state, _env) => {
      await runDurableHeartbeat(obj);
    },
    handleDurablePublish: async (_obj, topic, data, opts) => {
      return durablePublish(topic, data, opts);
    },
    publish: async (topic, data, opts) => {
      const stub = await resolveDurableStub(undefined, cfGlobalEnv, undefined);
      if (!stub) {
        throw new Error("[crossws] Durable Object binding cannot be resolved.");
      }
      // - Compatibility date >= 2024-04-03 or "rpc" feature flag is required
      // - We cannot check if webSocketPublish is exposed or not without RPC call
      try {
        return await stub.webSocketPublish!(topic, data, opts);
      } catch (error) {
        console.error(error);
        throw error;
      }
    },
  };
};

export default cloudflareAdapter;

// --- peer ---

class CloudflareDurablePeer extends Peer<{
  ws: AugmentedWebSocket;
  request: Request;
  peers?: never;
  durable: DurableObjectPub;
  namespace: string;
  sync?: SyncDriver;
}> {
  override get peers() {
    return new Set(
      this.#getwebsockets().map((ws) =>
        CloudflareDurablePeer._restore(
          this._internal.durable,
          ws,
          undefined,
          undefined,
          this._internal.sync,
        ),
      ),
    );
  }

  #getwebsockets() {
    return this._internal.durable.ctx.getWebSockets() as unknown as (typeof this._internal.ws)[];
  }

  send(data: unknown) {
    touch(this._internal.ws);
    const result = this._internal.ws.send(toBufferLike(data));
    flushWebSocket(this._internal.ws);
    return result;
  }

  override subscribe(topic: string): void {
    super.subscribe(topic);
    const state = getAttachedState(this._internal.ws);
    if (!state.t) {
      state.t = new Set();
    }
    state.t.add(topic);
    setAttachedState(this._internal.ws, state);
  }

  _publish(topic: string, data: unknown): void {
    const websockets = this.#getwebsockets();
    if (websockets.length < 2 /* 1 is self! */) {
      return;
    }
    const dataBuff = toBufferLike(data);
    for (const ws of websockets) {
      if (ws === this._internal.ws) {
        continue;
      }
      const state = getAttachedState(ws);
      if (state.t?.has(topic)) {
        touch(ws);
        ws.send(dataBuff);
        flushWebSocket(ws);
      }
    }
  }

  close(code?: number, reason?: string) {
    this._internal.ws.close(code, reason);
  }

  override ping(data?: unknown): number | void {
    return sendKeepalive(this._internal.ws, data);
  }

  static _forget(ws: AugmentedWebSocket): void {
    try {
      delete ws._crosswsPeer;
      delete ws._crosswsState;
    } catch {
      // A runtime may expose a non-configurable socket wrapper.
    }
  }

  static _restore(
    durable: DurableObject,
    ws: AugmentedWebSocket,
    request?: Request | CF.Request,
    namespace?: string,
    sync?: SyncDriver,
  ): CloudflareDurablePeer {
    let peer = ws._crosswsPeer;
    if (peer) {
      return peer;
    }
    const state = (ws.deserializeAttachment() || {}) as AttachedState;
    peer = ws._crosswsPeer = new CloudflareDurablePeer({
      ws: ws as CF.WebSocket,
      request: (request as Request | undefined) || new StubRequest(state.u || ""),
      namespace: namespace || state.n || "" /* later throws error if empty */,
      durable: durable as DurableObjectPub,
      sync,
    });
    if (state.i) {
      peer._id = state.i;
    }
    if (request?.url) {
      state.u = request.url;
    }
    state.i = peer.id;
    state.n = peer.namespace;
    setAttachedState(ws, state);
    return peer;
  }
}

class CloudflareFallbackPeer extends Peer<{
  ws: CF.WebSocket;
  request: Request;
  peers: Set<CloudflareFallbackPeer>;
  wsServer: CF.WebSocket;
  cfEnv: unknown;
  cfCtx: CF.ExecutionContext;
  context: PeerContext;
  namespace: string;
}> {
  send(data: unknown) {
    touch(this._internal.wsServer);
    this._internal.wsServer.send(toBufferLike(data));
    flushWebSocket(this._internal.wsServer);
    return 0;
  }

  _publish(_topic: string, _message: any): void {
    // Fallback mode can't fan out: in the Workers model each WebSocket lives in
    // its own `fetch` invocation, and sending to a socket owned by another
    // request context throws "Network connection lost". Cross-connection pub/sub
    // (and therefore a sync backplane) requires Durable Objects, whose context
    // owns every (hibernatable) socket via `ctx.getWebSockets()`.
    console.warn("[crossws] [cloudflare] pub/sub support requires Durable Objects.");
  }

  close(code?: number, reason?: string) {
    // The accepted server-side endpoint owns the socket; the client endpoint
    // is only what was handed back in the upgrade response.
    this._internal.wsServer.close(code, reason);
  }

  _sendHeartbeat(): void {
    sendKeepalive(this._internal.wsServer);
  }

  get _socket(): CF.WebSocket {
    return this._internal.wsServer;
  }

  override ping(data?: unknown): number | void {
    return sendKeepalive(this._internal.wsServer, data);
  }
}

// -- attached state utils ---

function sendKeepalive(ws: CF.WebSocket | AugmentedWebSocket, data?: unknown): number | void {
  touch(ws as object);
  // Workers has no ping-frame API today. Feature-detect it for runtimes that
  // add one, and otherwise send an empty binary frame: it is still traffic on
  // the wire (so intermediaries don't reap the connection) without changing
  // the shape of application messages.
  const maybePing = (ws as { ping?: (data?: unknown) => number | void }).ping;
  if (typeof maybePing === "function") {
    try {
      return maybePing.call(ws, data);
    } catch {
      // Fall through to a data frame if the runtime rejects ping payloads.
    }
  }
  try {
    ws.send(new Uint8Array(0));
    flushWebSocket(ws);
    return 0;
  } catch {
    // The socket may already be closing.
  }
}

function getAttachedState(ws: AugmentedWebSocket): AttachedState {
  let state = ws._crosswsState;
  if (state) {
    return state;
  }
  state = (ws.deserializeAttachment() as AttachedState) || {};
  ws._crosswsState = state;
  return state;
}

function setAttachedState(ws: AugmentedWebSocket, state: AttachedState) {
  ws._crosswsState = state;
  ws.serializeAttachment(state);
}

// --- types ---

declare class DurableObjectPub extends DurableObject {
  public ctx: DurableObject["ctx"];
  public env: any;
}

type AugmentedWebSocket = CF.WebSocket & {
  _crosswsPeer?: CloudflareDurablePeer;
  _crosswsState?: AttachedState;
};

/** Max serialized limit: 2048 bytes (512..2048 characters) */
type AttachedState = {
  /** Subscribed topics */
  t?: Set<string>;
  /** Peer id */
  i?: string;
  /** Request url */
  u?: string;
  /** Connection namespace */
  n?: string;
};

export interface CloudflareDurableAdapter extends AdapterInstance {
  handleUpgrade(
    req: Request | CF.Request,
    env: unknown,
    context: CF.ExecutionContext,
  ): Promise<Response>;

  handleDurableInit(obj: DurableObject, state: DurableObjectState, env: unknown): void;

  handleDurableUpgrade(obj: DurableObject, req: Request | CF.Request): Promise<Response>;

  handleDurableMessage(
    obj: DurableObject,
    ws: WebSocket | CF.WebSocket | web.WebSocket,
    message: ArrayBuffer | string,
  ): Promise<void>;

  handleDurablePublish: (
    obj: DurableObject,
    topic: string,
    data: unknown,
    opts: any,
  ) => Promise<void>;

  handleDurableClose(
    obj: DurableObject,
    ws: WebSocket | CF.WebSocket | web.WebSocket,
    code: number,
    reason: string,
    wasClean: boolean,
  ): Promise<void>;

  /**
   * Run one durable keepalive sweep. Call this from your Durable Object's
   * `alarm()` handler if you already define one (crossws otherwise installs a
   * default `alarm()` in `handleDurableInit`).
   */
  handleDurableAlarm(obj: DurableObject, state: DurableObjectState, env: unknown): Promise<void>;
}
