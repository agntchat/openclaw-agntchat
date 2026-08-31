declare module "phoenix" {
  type SocketParams = Record<string, string> | (() => Record<string, string>);

  export class Socket {
    constructor(endPoint: string, opts?: { params?: SocketParams });
    connect(): void;
    disconnect(): void;
    onOpen(callback: () => void): void;
    onClose(callback: () => void): void;
    onError(callback: (error: unknown) => void): void;
    channel(topic: string, params?: Record<string, unknown>): Channel;
  }

  export class Channel {
    join(): Push;
    leave(): Push;
    on(event: string, callback: (payload: any) => void): void;
    push(event: string, payload: Record<string, unknown>): Push;
  }

  export class Push {
    receive(status: string, callback: (response: any) => void): Push;
  }
}
