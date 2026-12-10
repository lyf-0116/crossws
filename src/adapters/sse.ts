import type { AdapterOptions, AdapterInstance, Adapter } from "../adapter.ts";
import type * as web from "../../types/web.ts";
import { toString } from "../utils.ts";
import { adapterUtils, DEFAULT_IDLE_TIMEOUT, getPeers } from "../adapter.ts";
import { AdapterHookable } from "../hooks.ts";
import { Message } from "../message.ts";
import { Peer, type PeerContext } from "../peer.ts";
import type { SyncDriver } from "../sync.ts";

// --- types ---

export interface SSEAdapter extends AdapterInstance {
  fetch(req: Request): Promise<Response>;
}

export interface SSEOptions extends AdapterOptions {
  bidir?: boolean;
}

// --- adapter ---

// https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events
const sseAdapter: Adapter<SSEAdapter, SSEOptions> = (opts = {}) => {
  const hooks = new AdapterHookable(opts);
  const globalPeers = new Map<string, Set<SSEPeer>>();
  const peersMap = opts.bidir ? new Map<string, SSEPeer>() : undefined;
  const baseUtils = adapterUtils(globalPeers, opts);
  const idleTimeoutMs = (opts.idleTimeout ?? DEFAULT_IDLE_TIMEOUT) * 1000;
  const livePeers = new Set<SSEPeer>();
  let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  const stopHeartbeat = () => {
    if (heartbeatTimer !== undefined) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = undefined;
    }
  };
  const startHeartbeat = () => {
    if (idleTimeoutMs <= 0 || heartbeatTimer !== undefined) {
      return;
    }
    heartbeatTimer = setInterval(() => {
      for (const peer of livePeers) {
        peer._sendComment("crossws-ping");
      }
    }, idleTimeoutMs);
    heartbeatTimer.unref?.();
  };

  return {
    ...baseUtils,
    fetch: async (request: Request) => {
      const { upgradeHeaders, endResponse, context, namespace } = await hooks.upgrade(request);
      if (endResponse) {
        return endResponse;
      }

      let peer: SSEPeer;

      if (opts.bidir && request.body && request.headers.has("x-crossws-id")) {
        // Accept bidirectional streaming request
        const id = request.headers.get("x-crossws-id")!;
        peer = peersMap?.get(id) as SSEPeer;
        if (!peer) {
          return new Response("invalid peer id", { status: 400 });
        }
        const closeCode = request.headers.get("x-crossws-close-code");
        if (closeCode !== null) {
          const code = Number.parseInt(closeCode, 10);
          const rawReason = request.headers.get("x-crossws-close-reason") || "";
          let reason = rawReason;
          try {
            reason = decodeURIComponent(rawReason);
          } catch {
            // Keep the raw value if it was not URI-encoded.
          }
          await peer._closeFromClient(code, reason);
          return new Response(null, { status: 204 });
        }
        const stream = request.body.pipeThrough(new TextDecoderStream());
        try {
          for await (const chunk of stream) {
            hooks.callHook("message", peer, new Message(chunk, peer));
          }
        } catch {
          await stream.cancel().catch(() => {});
        }
        return new Response(null, {});
      } else {
        // Add a new peer
        const ws = new SSEWebSocketStub();
        const peers = getPeers(globalPeers, namespace);
        peer = new SSEPeer({
          peers,
          peersMap,
          request,
          hooks,
          ws,
          context,
          namespace,
          sync: baseUtils.sync,
          livePeers,
          stopHeartbeat,
        });
        peers.add(peer);
        livePeers.add(peer);
        startHeartbeat();
        if (opts.bidir) {
          peersMap!.set(peer.id, peer);
          peer._sendEvent("crossws-id", peer.id);
        }
      }

      let headers: HeadersInit = {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      };

      if (opts.bidir) {
        headers["x-crossws-id"] = peer.id;
      }

      if (upgradeHeaders) {
        headers = new Headers(headers);
        for (const [key, value] of new Headers(upgradeHeaders)) {
          headers.set(key, value);
        }
      }

      return new Response(peer._sseStream, { headers });
    },
  };
};

export default sseAdapter;

// --- peer ---

class SSEPeer extends Peer<{
  peers: Set<SSEPeer>;
  peersMap?: Map<string, SSEPeer>;
  request: Request;
  ws: SSEWebSocketStub;
  hooks: AdapterHookable;
  context: PeerContext;
  namespace: string;
  sync?: SyncDriver;
  livePeers: Set<SSEPeer>;
  stopHeartbeat: () => void;
}> {
  _sseStream: ReadableStream; // server -> client
  _sseStreamController?: ReadableStreamDefaultController;
  _closed = false;

  constructor(_internal: SSEPeer["_internal"]) {
    super(_internal);
    _internal.ws.readyState = 0; /* CONNECTING */
    this._sseStream = new ReadableStream({
      start: (controller) => {
        _internal.ws.readyState = 1; /* OPEN */
        this._sseStreamController = controller;
        _internal.hooks.callHook("open", this);
      },
      cancel: () => {
        if (this._closed) {
          return;
        }
        this._closed = true;
        _internal.ws.readyState = 2; /* CLOSING */
        _internal.peers.delete(this);
        _internal.peersMap?.delete(this.id);
        this._cleanup();
        Promise.resolve(this._internal.hooks.callHook("close", this)).finally(() => {
          _internal.ws.readyState = 3; /* CLOSED */
        });
      },
    }).pipeThrough(new TextEncoderStream());
  }

  _sendEvent(event: string, data: string) {
    const lines = data.split("\n");
    this._sseStreamController?.enqueue(`event: ${event}\n${lines.map((l) => `data: ${l}`)}\n\n`);
  }

  _sendComment(comment: string) {
    // SSE comments are ignored by EventSource, so they keep the underlying
    // HTTP stream active without surfacing as application messages.
    this._sseStreamController?.enqueue(`: ${comment}\n\n`);
  }

  send(data: unknown) {
    this._sendEvent("message", toString(data));
    return 0;
  }

  _publish(topic: string, data: unknown) {
    const dataBuff = toString(data);
    for (const peer of this._internal.peers) {
      if (peer !== this && peer._topics.has(topic)) {
        peer._sendEvent("message", dataBuff);
      }
    }
  }

  close(code?: number, reason?: string) {
    if (this._closed || this._internal.ws.readyState !== 1 /* OPEN */) {
      return;
    }
    this._closed = true;
    this._sendEvent("crossws-close", JSON.stringify({ code, reason }));
    this._cleanup();
    this._internal.peers.delete(this);
    this._internal.peersMap?.delete(this.id);
    Promise.resolve(this._internal.hooks.callHook("close", this, { code, reason }));
    this._sseStreamController?.close();
    this._internal.ws.readyState = 3; /* CLOSED */
  }

  async _closeFromClient(code: number, reason: string) {
    if (this._closed) {
      return;
    }
    this._closed = true;
    this._cleanup();
    this._internal.peers.delete(this);
    this._internal.peersMap?.delete(this.id);
    await this._internal.hooks.callHook("close", this, { code, reason });
    this._sseStreamController?.close();
    this._internal.ws.readyState = 3; /* CLOSED */
  }

  _cleanup() {
    this._internal.livePeers.delete(this);
    if (this._internal.livePeers.size === 0) {
      this._internal.stopHeartbeat();
    }
  }
}

// --- web compat ---

class SSEWebSocketStub implements Partial<web.WebSocket> {
  readyState?: number | undefined;
}
