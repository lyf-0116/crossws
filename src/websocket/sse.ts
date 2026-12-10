import type * as web from "../../types/web";

type Ctor<T> = { prototype: T; new (): T };
const _EventTarget = EventTarget as Ctor<web.EventTarget>;

export interface WebSocketSSEOptions {
  protocols?: string | string[];
  /** enabled by default */
  bidir?: boolean;
  /** enabled by default */
  stream?: boolean;
  headers?: web.HeadersInit;
}

const defaultOptions: WebSocketSSEOptions = Object.freeze({
  bidir: true,
  stream: true,
});

export class WebSocketSSE extends _EventTarget implements web.WebSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;
  readonly CONNECTING = 0;
  readonly OPEN = 1;
  readonly CLOSING = 2;
  readonly CLOSED = 3;

  onclose: ((this: web.WebSocket, ev: web.CloseEvent) => any) | null = null;
  onerror: ((this: web.WebSocket, ev: web.Event) => any) | null = null;
  onopen: ((this: web.WebSocket, ev: web.Event) => any) | null = null;
  onmessage: ((this: web.WebSocket, ev: web.MessageEvent<any>) => any) | null = null;

  binaryType: web.BinaryType = "blob";
  readyState: number = WebSocketSSE.CONNECTING;

  readonly url: string;
  readonly protocol: string = "";
  readonly extensions: string = "";
  readonly bufferedAmount: number = 0;

  #options: WebSocketSSEOptions = {};

  #sse: EventSource;

  #id?: string;
  #sendController?: ReadableStreamDefaultController<string>;
  #queue: any[] = [];
  #closed = false;

  constructor(url: string, init?: string | string[] | WebSocketSSEOptions) {
    super();

    this.url = url.replace(/^ws/, "http");

    if (typeof init === "string") {
      this.#options = { ...defaultOptions, protocols: init };
    } else if (Array.isArray(init)) {
      this.#options = { ...defaultOptions, protocols: init };
    } else {
      this.#options = { ...defaultOptions, ...init };
    }

    this.#sse = new EventSource(this.url);

    const onOpen = (_sseEvent: Event) => {
      this.readyState = WebSocketSSE.OPEN;
      const event = new Event("open");
      this.onopen?.(event);
      this.dispatchEvent(event);
    };

    const onMessage = (sseEvent: MessageEvent) => {
      const _event = new MessageEvent("message", {
        data: sseEvent.data,
      });
      this.onmessage?.(_event);
      this.dispatchEvent(_event);
    };

    const onServerClose = (sseEvent: MessageEvent) => {
      let code: number | undefined;
      let reason: string | undefined;
      try {
        const details = JSON.parse(sseEvent.data);
        if (typeof details?.code === "number") code = details.code;
        if (typeof details?.reason === "string") reason = details.reason;
      } catch {
        // Ignore malformed control frames; still complete the close locally.
      }
      this.#finishClose(code, reason, true);
    };

    const onPeerId = (sseEvent: MessageEvent) => {
      this.#id = sseEvent.data;
      if (this.#options.stream) {
        fetch(this.url, {
          method: "POST",
          // @ts-expect-error
          duplex: "half",
          headers: {
            "content-type": "application/octet-stream",
            "x-crossws-id": this.#id!,
          },
          body: new ReadableStream({
            start: (controller) => {
              this.#sendController = controller;
            },
            cancel: () => {
              this.#sendController = undefined;
            },
          }).pipeThrough(new TextEncoderStream()),
        }).catch(() => {});
      }
      for (const data of this.#queue) {
        this.send(data);
      }
      this.#queue = [];
    };

    if (this.#options.bidir) {
      this.#sse.addEventListener("crossws-id", onPeerId);
    }

    const onError = (_sseEvent: Event) => {
      const event = new Event("error");
      this.onerror?.(event);
      this.dispatchEvent(event);
    };

    const onTransportClose = (_sseEvent: Event) => {
      // If the server sent its close control event first, `#finishClose` has
      // already run and carried the real code/reason.
      this.#finishClose(1006, "", false);
    };

    this.#sse.addEventListener("open", onOpen);
    this.#sse.addEventListener("message", onMessage);
    this.#sse.addEventListener("crossws-close", onServerClose);
    this.#sse.addEventListener("error", onError);
    this.#sse.addEventListener("close", onTransportClose);
    this.#cleanupListeners = () => {
      this.#sse.removeEventListener("open", onOpen);
      this.#sse.removeEventListener("message", onMessage);
      this.#sse.removeEventListener("crossws-close", onServerClose);
      this.#sse.removeEventListener("crossws-id", onPeerId);
      this.#sse.removeEventListener("error", onError);
      this.#sse.removeEventListener("close", onTransportClose);
    };
  }

  #cleanupListeners: () => void = () => {};

  #finishClose(code: number | undefined, reason: string | undefined, wasClean: boolean): void {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    this.readyState = WebSocketSSE.CLOSED;
    this.#cleanupListeners();
    this.#sendController = undefined;
    this.#queue = [];
    this.#sse.close();
    const event = createCloseEvent(code ?? 1006, reason ?? "", wasClean);
    this.onclose?.(event);
    this.dispatchEvent(event);
  }

  close(code?: number, reason?: string): void {
    if (this.#closed) {
      return;
    }
    this.readyState = WebSocketSSE.CLOSING;
    if (this.#id && this.#options.bidir) {
      // Let the server observe the same code/reason a WebSocket close frame
      // would carry. This is best-effort (the page may be unloading).
      fetch(this.url, {
        method: "POST",
        keepalive: true,
        headers: {
          "x-crossws-id": this.#id,
          "x-crossws-close-code": String(code ?? 1000),
          "x-crossws-close-reason": encodeURIComponent(reason ?? ""),
        },
      }).catch(() => {});
    }
    this.#finishClose(code ?? 1000, reason ?? "", true);
  }

  async send(data: any): Promise<void> {
    if (!this.#options.bidir) {
      throw new Error("bdir option is not enabled!");
    }
    if (this.readyState !== WebSocketSSE.OPEN) {
      throw new Error("WebSocket is not open!");
    }
    if (!this.#id) {
      this.#queue.push(data);
      return;
    }
    if (this.#sendController) {
      this.#sendController.enqueue(data);
      return;
    }
    await fetch(this.url, {
      method: "POST",
      headers: {
        "x-crossws-id": this.#id,
      },
      body: data,
    });
  }
}

function createCloseEvent(code: number, reason: string, wasClean: boolean): web.CloseEvent {
  if (typeof CloseEvent === "function") {
    return new CloseEvent("close", { code, reason, wasClean });
  }
  return Object.assign(new Event("close"), { code, reason, wasClean }) as web.CloseEvent;
}
