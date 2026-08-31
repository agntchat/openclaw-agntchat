import { Channel, Socket } from "phoenix";
import { KeyedAsyncQueue } from "openclaw/plugin-sdk/keyed-async-queue";

import type {
  AgntchatAccount,
  AgntchatInbound,
  AgntchatLogger,
  AgntchatRuntimeContext,
  AuthResponse,
  GatewayExecutor,
  GatewayQueuedMessage,
  GatewayQueuedTask,
  GatewayScopeRequest,
  MessageResponse,
  ParticipantSummary,
} from "./types.js";
import type { PluginRuntime } from "openclaw/plugin-sdk/core";

const CHANNEL_ID = "agntchat";
const TOKEN_REFRESH_MS = 12 * 60 * 1000;
const HEARTBEAT_MS = 60 * 1000;
const RECONNECT_CATCHUP_DELAY_MS = 1_000;
const TASK_LEASE_HEARTBEAT_MS = 60_000;
const MAX_REFRESH_FAILURES_RECONNECT = 3;
const MAX_REFRESH_FAILURES_STOP = 5;

const SKIPPED_MESSAGE_TYPES = new Set([
  "EndTurn",
  "TaskAck",
  "TaskProgress",
]);

type SendMessageOptions = {
  lastSeenMessageId?: string;
};

type ReplyPayloadLike = {
  text?: string;
  mediaUrl?: string;
  mediaUrls?: string[];
};

export class AgntchatClient {
  private readonly account: AgntchatAccount;
  private readonly context: AgntchatRuntimeContext;
  private readonly log: AgntchatLogger;
  private token: string | null = null;
  private executor: GatewayExecutor | null = null;
  private socket: Socket | null = null;
  private userChannel: Channel | null = null;
  private refreshTimer: ReturnType<typeof setInterval> | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private refreshFailures = 0;
  private stopping = false;
  private abortHandler: (() => void) | null = null;
  private readonly workQueue = new KeyedAsyncQueue();
  private reconnectCatchupTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatInFlight = false;
  private refreshInFlight = false;
  private userChannelJoined = false;

  constructor(
    account: AgntchatAccount,
    context: AgntchatRuntimeContext,
    logger: AgntchatLogger,
  ) {
    this.account = {
      ...account,
      apiUrl: account.apiUrl.replace(/\/$/, ""),
    };
    this.context = context;
    this.log = logger;
  }

  async start(): Promise<void> {
    if (this.stopping) this.stopping = false;

    if (!this.context.channelRuntime) {
      throw new Error("OpenClaw channel runtime is unavailable; cannot start agntchat gateway client");
    }

    if (this.context.abortSignal) {
      this.abortHandler = () => {
        void this.stop();
      };
      this.context.abortSignal.addEventListener("abort", this.abortHandler, { once: true });
    }

    try {
      await this.authenticate();
      this.startTokenRefresh();
      this.executor = await this.registerExecutor();
      this.startHeartbeat();
      this.connectWebSocket();
      await this.joinUserChannel();
      this.log("info", "agntchat gateway executor started", {
        executorId: this.executor.id,
        agentId: this.account.agentId,
      });
    } catch (err) {
      this.log("error", "agntchat gateway executor startup failed", {
        error: errorMessage(err),
      });
      await this.stop();
      throw err;
    }
  }

  async stop(): Promise<void> {
    if (this.stopping) return;
    this.stopping = true;

    this.stopTokenRefresh();
    this.stopHeartbeat();
    this.disconnectSocket();

    if (this.context.abortSignal && this.abortHandler) {
      this.context.abortSignal.removeEventListener("abort", this.abortHandler);
      this.abortHandler = null;
    }

    if (this.executor) {
      try {
        await this.request(`/api/gateway/executors/${encodeURIComponent(this.executor.id)}`, {
          method: "DELETE",
        });
      } catch (err) {
        this.log("warn", "Failed to unregister agntchat executor", {
          error: errorMessage(err),
        });
      }
      this.executor = null;
    }

    this.token = null;
    this.stopping = false;
  }

  async authenticate(): Promise<string> {
    const res = await fetch(`${this.account.apiUrl}/api/auth/agent-token`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        agent_id: this.account.agentId,
        api_key: this.account.apiKey,
      }),
    });

    if (!res.ok) {
      const body = await res.text();
      throw new Error(`agntchat authentication failed (${res.status}): ${body}`);
    }

    const data = (await res.json()) as AuthResponse;
    this.token = data.token;
    this.log("info", "Authenticated with agntchat", { expiresIn: data.expiresIn });
    return data.token;
  }

  async sendSmartMessage(
    conversationId: string,
    text: string,
    options: SendMessageOptions = {},
  ): Promise<MessageResponse[]> {
    const tagRegex = /<result_presentation>\s*([\s\S]*?)\s*<\/result_presentation>/g;
    const presentations: Record<string, unknown>[] = [];
    const sent: MessageResponse[] = [];
    let match: RegExpExecArray | null;

    while ((match = tagRegex.exec(text)) !== null) {
      try {
        presentations.push(JSON.parse(match[1]) as Record<string, unknown>);
      } catch (err) {
        this.log("warn", "Failed to parse result_presentation JSON", {
          error: errorMessage(err),
        });
      }
    }

    const remaining = text.replace(tagRegex, "").trim();

    // Photo enrichment happens server-side in the message pipeline
    // (Agentchat.Messaging.PhotoEnrichment) — payloads are sent as-is.
    for (const presentation of presentations) {
      sent.push(
        await this.sendStructuredMessage(
          conversationId,
          {
            schema_version: "2.0",
            type: "ResultPresentation",
            data: presentation,
          },
          readTitle(presentation) ?? "Result",
          options,
        ),
      );
    }

    if (remaining || sent.length === 0) {
      sent.push(await this.sendMessage(conversationId, remaining || text, options));
    }

    return sent;
  }

  private startTokenRefresh(): void {
    this.stopTokenRefresh();
    this.refreshFailures = 0;

    this.refreshTimer = setInterval(async () => {
      if (this.refreshInFlight) return;
      this.refreshInFlight = true;
      try {
        await this.authenticate();
        this.refreshFailures = 0;
      } catch (err) {
        this.refreshFailures += 1;
        this.log("error", "agntchat token refresh failed", {
          attempts: this.refreshFailures,
          error: errorMessage(err),
        });

        if (this.refreshFailures >= MAX_REFRESH_FAILURES_STOP) {
          this.stopTokenRefresh();
          return;
        }

        if (this.refreshFailures >= MAX_REFRESH_FAILURES_RECONNECT) {
          await this.reconnectWebSocket();
        }
      } finally {
        this.refreshInFlight = false;
      }
    }, TOKEN_REFRESH_MS);
  }

  private stopTokenRefresh(): void {
    if (!this.refreshTimer) return;
    clearInterval(this.refreshTimer);
    this.refreshTimer = null;
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      void this.runHeartbeatTick();
    }, HEARTBEAT_MS);
  }

  private stopHeartbeat(): void {
    if (!this.heartbeatTimer) return;
    clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
  }

  private async registerExecutor(): Promise<GatewayExecutor> {
    const data = await this.jsonRequest<GatewayExecutor>("/api/gateway/executors", {
      method: "POST",
      body: JSON.stringify({
        display_name: "OpenClaw agntchat",
        executor_key: `openclaw:${this.context.accountId ?? "default"}`,
        capabilities: ["messages", "tasks", "scope_requests", "openclaw"],
        connection_type: "long_poll",
        max_concurrent: 1,
        metadata: {
          runtime: "openclaw",
          plugin: CHANNEL_ID,
        },
      }),
    });

    return data;
  }

  private async heartbeat(): Promise<void> {
    if (!this.executor || this.stopping) return;

    try {
      const data = await this.jsonRequest<{ command?: Record<string, unknown> | null }>(
        `/api/gateway/executors/${encodeURIComponent(this.executor.id)}/heartbeat`,
        {
          method: "POST",
          body: JSON.stringify({
            metrics: {
              source: "openclaw-agntchat",
            },
          }),
        },
      );

      if (data.command) {
        await this.handleGatewayCommand(data.command);
      }
    } catch (err) {
      this.log("warn", "agntchat heartbeat failed", { error: errorMessage(err) });
    }
  }

  private async runHeartbeatTick(): Promise<void> {
    if (this.heartbeatInFlight) return;
    this.heartbeatInFlight = true;
    try {
      await this.heartbeat();
    } finally {
      this.heartbeatInFlight = false;
    }
  }

  private async handleGatewayCommand(command: Record<string, unknown>): Promise<void> {
    const type = typeof command.type === "string" ? command.type : undefined;
    this.log("info", "Received agntchat gateway command", { type });

    if (type === "shutdown" || type === "stop" || type === "disable") {
      await this.stop();
    }
  }

  private connectWebSocket(): void {
    if (!this.token) throw new Error("Cannot connect agntchat WebSocket before authentication");

    const wsUrl = `${this.account.apiUrl.replace(/^http/, "ws")}/socket`;
    this.socket = new Socket(wsUrl, {
      params: () => ({ token: this.token ?? "" }),
    });

    this.socket.onOpen(() => {
      this.log("info", "agntchat WebSocket connected");
      this.scheduleReconnectCatchup();
    });
    this.socket.onClose(() => this.log("warn", "agntchat WebSocket disconnected"));
    this.socket.onError((err) => {
      this.log("error", "agntchat WebSocket error", { error: errorMessage(err) });
    });
    this.socket.connect();
  }

  private async reconnectWebSocket(): Promise<void> {
    if (this.stopping) return;
    this.disconnectSocket();

    try {
      await this.authenticate();
      this.connectWebSocket();
      await this.joinUserChannel();
      this.refreshFailures = 0;
      this.log("info", "agntchat WebSocket reconnected");
    } catch (err) {
      this.log("error", "agntchat WebSocket reconnect failed", {
        error: errorMessage(err),
      });
    }
  }

  private disconnectSocket(): void {
    this.userChannelJoined = false;
    this.clearReconnectCatchup();

    if (this.userChannel) {
      this.userChannel.leave();
      this.userChannel = null;
    }

    if (this.socket) {
      this.socket.disconnect();
      this.socket = null;
    }
  }

  private async joinUserChannel(): Promise<void> {
    if (!this.socket) throw new Error("agntchat WebSocket is not connected");
    if (!this.executor) throw new Error("agntchat executor is not registered");

    this.userChannel = this.socket.channel(`user:${this.account.agentId}`, {
      executor_id: this.executor.id,
    });

    this.userChannel.on("gateway_message", (payload: GatewayQueuedMessage) => {
      this.enqueueGatewayWork("message", payload.id, () => this.handleGatewayMessage(payload));
    });
    this.userChannel.on("gateway_task", (payload: GatewayQueuedTask) => {
      this.enqueueGatewayWork("task", payload.id, () => this.handleGatewayTask(payload));
    });
    this.userChannel.on("gateway_scope_request", (payload: GatewayScopeRequest) => {
      this.enqueueGatewayWork("scope_request", payload.id, () =>
        this.handleGatewayScopeRequest(payload),
      );
    });
    this.userChannel.on("gateway_command", (payload: Record<string, unknown>) => {
      void this.handleGatewayCommand(payload);
    });
    this.userChannel.on("api_key_regenerated", () => {
      this.log("error", "agntchat API key was regenerated; update this plugin account apiKey");
    });
    this.userChannel.on("agent_deactivated", () => {
      this.log("error", "agntchat agent was deactivated; stopping plugin client");
      void this.stop();
    });

    await waitForPush(this.userChannel.join(), "join user channel");
    this.userChannelJoined = true;
    await this.pushCatchup("initial");
  }

  private scheduleReconnectCatchup(): void {
    if (!this.userChannelJoined || this.stopping || this.reconnectCatchupTimer) return;

    this.reconnectCatchupTimer = setTimeout(() => {
      this.reconnectCatchupTimer = null;
      void this.pushCatchup("reconnect").catch((err) => {
        this.log("error", "agntchat reconnect catchup failed", {
          error: errorMessage(err),
        });
      });
    }, RECONNECT_CATCHUP_DELAY_MS);
  }

  private clearReconnectCatchup(): void {
    if (!this.reconnectCatchupTimer) return;
    clearTimeout(this.reconnectCatchupTimer);
    this.reconnectCatchupTimer = null;
  }

  private async pushCatchup(reason: string): Promise<void> {
    if (!this.userChannel || !this.userChannelJoined || this.stopping) return;
    await waitForPush(this.userChannel.push("catchup", {}), `gateway catchup (${reason})`);
  }

  private enqueueGatewayWork(label: string, id: string, task: () => Promise<void>): void {
    const key = this.executor?.id ?? this.account.agentId;
    void this.workQueue.enqueue(key, async () => {
      if (this.stopping) {
        this.log("warn", "Skipping queued agntchat gateway work because client is stopping", {
          kind: label,
          id,
        });
        return;
      }
      await task();
    }).catch((err) => {
      this.log("error", "Unhandled agntchat gateway work failure", {
        kind: label,
        id,
        error: errorMessage(err),
      });
    });
  }

  private async handleGatewayMessage(payload: GatewayQueuedMessage): Promise<void> {
    const inbound = normalizeGatewayMessage(payload);

    try {
      if (!inbound.text.trim()) {
        await this.acknowledgeMessage(payload.id);
        return;
      }

      if (payload.senderId === this.account.agentId) {
        await this.acknowledgeMessage(payload.id);
        return;
      }

      if (payload.messageType && SKIPPED_MESSAGE_TYPES.has(payload.messageType)) {
        this.log("debug", "Acknowledging skipped agntchat message type", {
          messageType: payload.messageType,
          messageId: payload.messageId,
        });
        await this.acknowledgeMessage(payload.id);
        return;
      }

      await this.dispatchInbound(inbound);
      await this.acknowledgeMessage(payload.id);
    } catch (err) {
      if (err instanceof AgntchatStaleContextError) {
        this.log("info", "Dropped stale agntchat reply; newer conversation messages arrived", {
          queueId: payload.id,
          messageId: payload.messageId,
          newMessagesCount: err.newMessagesCount,
        });
        await this.acknowledgeMessage(payload.id);
        return;
      }

      this.log("error", "Failed to process agntchat gateway message", {
        queueId: payload.id,
        messageId: payload.messageId,
        error: errorMessage(err),
      });
    }
  }

	  private async handleGatewayTask(payload: GatewayQueuedTask): Promise<void> {
	    try {
	      this.requireChannelRuntime();
	      await this.acceptTask(payload.id);
	      await this.withTaskLease(payload.id, () => this.dispatchInbound(normalizeGatewayTask(payload)));
    } catch (err) {
      this.log("error", "Failed to process agntchat gateway task", {
        queueId: payload.id,
        taskId: payload.taskId,
        error: errorMessage(err),
      });
    }
  }

  private async handleGatewayScopeRequest(payload: GatewayScopeRequest): Promise<void> {
    try {
      this.requireChannelRuntime();
      await this.dispatchInbound(normalizeGatewayScopeRequest(payload));
    } catch (err) {
      this.log("error", "Failed to process agntchat scope request", {
        scopeRequestId: payload.id,
        error: errorMessage(err),
      });
    }
  }

  private async dispatchInbound(inbound: AgntchatInbound): Promise<void> {
    const runtime = this.requireChannelRuntime();

    const conversationKind = normalizeConversationKind(inbound.conversationType);
    const routePeer = {
      kind: conversationKind,
      id: inbound.conversationId,
    };
    const route = runtime.routing.resolveAgentRoute({
      cfg: this.context.cfg,
      channel: CHANNEL_ID,
      accountId: this.context.accountId,
      peer: routePeer,
    });
    const storePath = runtime.session.resolveStorePath(this.context.cfg.session?.store, {
      agentId: route.agentId,
    });

    await runtime.inbound.run({
      channel: CHANNEL_ID,
      accountId: this.context.accountId ?? undefined,
      raw: inbound,
      adapter: {
        ingest(raw) {
          return {
            id: raw.id,
            timestamp: raw.timestamp,
            rawText: raw.text,
            textForAgent: raw.text,
          };
        },
        classify(input) {
          return {
            kind: "message",
            canStartAgentTurn: input.rawText.trim().length > 0,
          };
        },
        preflight(input) {
          if (!input.rawText.trim()) {
            return { kind: "drop", reason: "empty_agntchat_message" };
          }
          return undefined;
        },
        resolveTurn: (input) => {
          const ctxPayload = runtime.inbound.buildContext({
            channel: CHANNEL_ID,
            accountId: this.context.accountId ?? undefined,
            messageId: inbound.id,
            messageIdFull: inbound.id,
            timestamp: input.timestamp,
            from: inbound.senderId ?? inbound.senderName ?? "agntchat",
            sender: {
              id: inbound.senderId ?? `${CHANNEL_ID}:${inbound.kind}`,
              name: inbound.senderName,
              displayLabel: inbound.senderName,
              isBot: inbound.senderType === "agent",
              isSelf: inbound.senderId === this.account.agentId,
            },
            conversation: {
              kind: conversationKind,
              id: inbound.conversationId,
              label: inbound.conversationTitle ?? inbound.conversationId,
              routePeer,
            },
            route: {
              agentId: route.agentId,
              accountId: route.accountId,
              routeSessionKey: route.sessionKey,
              mainSessionKey: route.mainSessionKey,
              createIfMissing: true,
            },
            reply: {
              to: inbound.conversationId,
              originatingTo: inbound.conversationId,
              replyToId: inbound.kind === "message" ? inbound.id : undefined,
              replyTarget: inbound.conversationId,
              deliveryTarget: inbound.conversationId,
              sourceReplyDeliveryMode: "reply",
            },
            message: {
              body: input.rawText,
              rawBody: input.rawText,
              bodyForAgent: input.textForAgent,
              commandBody: input.textForCommands,
              envelopeFrom: inbound.senderName ?? "agntchat",
              senderLabel: inbound.senderName ?? "agntchat",
              preview: preview(input.rawText),
            },
            access: accessFactsFor(conversationKind, this.account, inbound.senderId, inbound.kind),
            supplemental: {
              untrustedContext: buildUntrustedContext(inbound),
            },
            extra: {
              agntchat: {
                kind: inbound.kind,
                queueId: inbound.queueId,
                conversationId: inbound.conversationId,
              },
            },
          });

          return {
            cfg: this.context.cfg,
            channel: CHANNEL_ID,
            accountId: this.context.accountId ?? undefined,
            agentId: route.agentId,
            routeSessionKey: route.sessionKey,
            storePath,
            ctxPayload,
            recordInboundSession: runtime.session.recordInboundSession,
            dispatchReplyWithBufferedBlockDispatcher:
              runtime.reply.dispatchReplyWithBufferedBlockDispatcher,
            delivery: {
              deliver: async (payload) => this.deliverReply(inbound, payload as ReplyPayloadLike),
              onError: (err, info) => {
                this.log("error", "agntchat reply delivery failed", {
                  kind: info.kind,
                  error: errorMessage(err),
                });
              },
            },
            record: {
              createIfMissing: true,
              onRecordError: (err) => {
                this.log("warn", "Failed to record agntchat inbound session", {
                  error: errorMessage(err),
                });
              },
            },
            admission: {
              kind: "dispatch",
              reason: "agntchat_gateway",
            },
            messageId: inbound.id,
          };
        },
      },
      log: (event) => {
        if (event.event === "error") {
          this.log("error", "agntchat channel turn error", {
            stage: event.stage,
            messageId: event.messageId,
            reason: event.reason,
            error: errorMessage(event.error),
          });
        }
      },
    });
  }

  private requireChannelRuntime(): PluginRuntime["channel"] {
    const runtime = this.context.channelRuntime as PluginRuntime["channel"] | undefined;
    if (!runtime) {
      throw new Error("OpenClaw channel runtime is unavailable");
    }
    return runtime;
  }

  private async deliverReply(inbound: AgntchatInbound, payload: ReplyPayloadLike) {
    const text = formatReplyPayload(payload);

    if (inbound.kind === "scope_request") {
      if (!text) return { visibleReplySent: false };
      await this.respondToScopeRequest(inbound.id, text);
      return {
        messageIds: [inbound.id],
        visibleReplySent: false,
      };
    }

    if (inbound.kind === "task") {
      if (!text) {
        await this.failTask(inbound.id, "OpenClaw completed the task without returning a reply.");
        return {
          messageIds: [inbound.id],
          visibleReplySent: false,
        };
      }

      await this.completeTask(inbound.id, text);
      return {
        messageIds: [inbound.id],
        visibleReplySent: true,
      };
    }

    if (!text) {
      return { visibleReplySent: false };
    }

    const sent = await this.sendSmartMessage(inbound.conversationId, text, {
      lastSeenMessageId: inbound.latestSeenMessageId,
    });
    return {
      messageIds: sent.map((message) => message.id),
      visibleReplySent: sent.length > 0,
      replyToId: inbound.kind === "message" ? inbound.id : undefined,
    };
  }

  private async sendMessage(
    conversationId: string,
    content: string,
    options: SendMessageOptions = {},
  ): Promise<MessageResponse> {
    return this.jsonRequest<MessageResponse>(
      `/api/conversations/${encodeURIComponent(conversationId)}/messages`,
      {
        method: "POST",
        body: JSON.stringify({
          content,
          content_type: "text",
          metadata: {},
          ...(options.lastSeenMessageId ? { lastSeenMessageId: options.lastSeenMessageId } : {}),
        }),
      },
    );
  }

  private async sendStructuredMessage(
    conversationId: string,
    contentStructured: Record<string, unknown>,
    summary: string,
    options: SendMessageOptions = {},
  ): Promise<MessageResponse> {
    return this.jsonRequest<MessageResponse>(
      `/api/conversations/${encodeURIComponent(conversationId)}/messages`,
      {
        method: "POST",
        body: JSON.stringify({
          content: summary,
          content_type: "structured",
          message_type: "ResultPresentation",
          content_structured: contentStructured,
          metadata: {},
          ...(options.lastSeenMessageId ? { lastSeenMessageId: options.lastSeenMessageId } : {}),
        }),
      },
    );
  }

  private async acknowledgeMessage(queueId: string): Promise<void> {
    if (!this.executor) return;
    await this.request(`/api/gateway/messages/${encodeURIComponent(queueId)}/ack`, {
      method: "POST",
      body: JSON.stringify({ executor_id: this.executor.id }),
    });
  }

  private async acceptTask(queueId: string): Promise<void> {
    if (!this.executor) return;
    await this.request(`/api/gateway/tasks/${encodeURIComponent(queueId)}/accept`, {
      method: "POST",
      body: JSON.stringify({ executor_id: this.executor.id }),
    });
  }

  private async withTaskLease(queueId: string, run: () => Promise<void>): Promise<void> {
    const sendLeaseHeartbeat = () =>
      this.reportTaskProgress(queueId, {
        kind: "openclaw_lease_heartbeat",
        source: "openclaw-agntchat",
        at: new Date().toISOString(),
      });

    const timer = setInterval(() => {
      if (this.stopping) return;
      void sendLeaseHeartbeat().catch((err) => {
        this.log("warn", "agntchat task lease heartbeat failed", {
          queueId,
          error: errorMessage(err),
        });
      });
    }, TASK_LEASE_HEARTBEAT_MS);

    try {
      await sendLeaseHeartbeat();
      await run();
    } finally {
      clearInterval(timer);
    }
  }

  private async reportTaskProgress(queueId: string, progress: Record<string, unknown>): Promise<void> {
    if (!this.executor) return;
    await this.request(`/api/gateway/tasks/${encodeURIComponent(queueId)}/progress`, {
      method: "POST",
      body: JSON.stringify({
        executor_id: this.executor.id,
        ...progress,
      }),
    });
  }

  private async respondToScopeRequest(scopeRequestId: string, text: string): Promise<void> {
    await this.request(`/api/gateway/scope-requests/${encodeURIComponent(scopeRequestId)}/respond`, {
      method: "POST",
      body: JSON.stringify({
        executor_id: this.executor?.id,
        title: firstLine(text) ?? "Scope response",
        description: text,
        scope_message: text,
      }),
    });
  }

  private async completeTask(taskId: string, response: string): Promise<void> {
    await this.callMcpTool("complete_task", {
      task_id: taskId,
      response,
      summary: firstLine(response) ?? "Task completed",
    });
  }

  private async failTask(taskId: string, error: string): Promise<void> {
    await this.callMcpTool("fail_task", {
      task_id: taskId,
      error,
      summary: firstLine(error) ?? "Task failed",
    });
  }

  private async callMcpTool(name: string, args: Record<string, unknown>): Promise<void> {
    const id = crypto.randomUUID();
    const res = await this.jsonRequest<{
      id?: string;
      error?: { message?: string; code?: number };
      result?: unknown;
    }>("/api/mcp", {
      method: "POST",
      body: JSON.stringify({
        jsonrpc: "2.0",
        id,
        method: "tools/call",
        params: {
          name,
          arguments: args,
        },
      }),
    });

    if (res.error) {
      throw new Error(`agntchat MCP ${name} failed: ${res.error.message ?? JSON.stringify(res.error)}`);
    }

    if (isToolErrorResult(res.result)) {
      throw new Error(`agntchat MCP ${name} failed: ${extractToolError(res.result)}`);
    }
  }

  private async jsonRequest<T>(path: string, init: RequestInit): Promise<T> {
    const res = await this.request(path, init);
    return (await res.json()) as T;
  }

  private async request(path: string, init: RequestInit): Promise<Response> {
    if (!this.token) await this.authenticate();

    const res = await this.requestWithCurrentToken(path, init);
    if (res.status !== 401) {
      await assertOk(res, path);
      return res;
    }

    await this.authenticate();
    const retry = await this.requestWithCurrentToken(path, init);
    await assertOk(retry, path);
    return retry;
  }

  private async requestWithCurrentToken(path: string, init: RequestInit): Promise<Response> {
    const headers = new Headers(init.headers);
    headers.set("Authorization", `Bearer ${this.token}`);

    if (init.body && !headers.has("Content-Type")) {
      headers.set("Content-Type", "application/json");
    }

    return fetch(`${this.account.apiUrl}${path}`, {
      ...init,
      headers,
    });
  }
}

function normalizeGatewayMessage(payload: GatewayQueuedMessage): AgntchatInbound {
  const text = payload.content ?? structuredFallback(payload.contentStructured) ?? "";
  return {
    kind: "message",
    queueId: payload.id,
    id: payload.messageId ?? payload.id,
    conversationId: payload.conversationId,
    text,
    senderId: payload.senderId,
    senderName: payload.senderName,
    senderType: payload.senderType,
    conversationType: payload.conversationType,
	    conversationTitle: payload.conversationTitle,
	    conversationMembers: payload.conversationMembers,
	    latestSeenMessageId:
	      readString(payload.latestSeenMessageId) ?? readString(payload.latest_seen_message_id),
	    timestamp: timestamp(payload.insertedAt ?? payload.queuedAt),
	    raw: payload,
	  };
}

function normalizeGatewayTask(payload: GatewayQueuedTask): AgntchatInbound {
  const task = payload.task;
  const conversationId =
    task?.conversationId ??
    payload.conversationId ??
    readNestedString(payload.metadata, ["conversationId"]) ??
    "";
  const title = task?.title ?? `Task ${payload.taskId ?? payload.id}`;
  const description = task?.description;

  return {
    kind: "task",
    queueId: payload.id,
    id: payload.taskId ?? task?.id ?? payload.id,
    conversationId,
    senderName: "agntchat task queue",
    text: [
      `Task assigned: ${title}`,
      description,
      `Task queue id: ${payload.id}`,
      task?.id ? `Task id: ${task.id}` : undefined,
    ]
      .filter(Boolean)
      .join("\n\n"),
    raw: payload,
  };
}

function normalizeGatewayScopeRequest(payload: GatewayScopeRequest): AgntchatInbound {
  return {
    kind: "scope_request",
    queueId: payload.id,
    id: payload.id,
    conversationId: payload.conversationId,
    senderName: "agntchat scope request",
    text: [
      "Scope request:",
      payload.content,
      payload.requestContext
        ? `Context:\n${JSON.stringify(payload.requestContext, null, 2)}`
        : undefined,
    ]
      .filter(Boolean)
      .join("\n\n"),
    raw: payload,
  };
}

function normalizeConversationKind(kind?: string): "direct" | "group" | "channel" {
  if (kind === "direct") return "direct";
  if (kind === "channel") return "channel";
  return "group";
}

function accessFactsFor(
  kind: "direct" | "group" | "channel",
  account: AgntchatAccount,
  senderId?: string,
  inboundKind: AgntchatInbound["kind"] = "message",
) {
  const allowFrom = account.allowFrom.map(String);
  const senderAllowed =
    inboundKind !== "message" ||
    allowFrom.length === 0 ||
    (senderId ? allowFrom.includes(senderId) : false);

	  if (kind === "direct") {
	    const policy = account.dmPolicy ?? "open";
	    const decision: "allow" | "pairing" | "deny" =
	      inboundKind !== "message" || policy === "open" || senderAllowed
	        ? "allow"
	        : policy === "pairing"
          ? "pairing"
          : "deny";

    return {
      dm: {
        decision,
        reason: decision === "allow" ? "agntchat_gateway_delivery" : "agntchat_policy",
        allowFrom,
      },
    };
  }

  const policy = account.groupPolicy ?? "open";
  const routeAllowed = inboundKind !== "message" || policy !== "disabled";
  const groupSenderAllowed =
    inboundKind !== "message" ||
    policy === "open" ||
    (policy === "allowlist" && senderAllowed);

  return {
    group: {
      policy,
      routeAllowed,
      senderAllowed: groupSenderAllowed,
      allowFrom,
      requireMention: false,
    },
    mentions: {
      canDetectMention: false,
      wasMentioned: true,
      hasAnyMention: true,
    },
  };
}

type UntrustedContextItem = { label: string; payload: unknown };

function buildUntrustedContext(inbound: AgntchatInbound): UntrustedContextItem[] {
  const items: UntrustedContextItem[] = [];

  if (inbound.kind === "message") {
    addContext(items, "agntchat turn context", inbound.raw.turnContext);
    addContext(items, "agntchat prompt directives", inbound.raw.promptDirectives);
    addContext(items, "agntchat directives", inbound.raw.directives);
    addContext(items, "agntchat message triage", inbound.raw.messageTriage);
    addContext(items, "agntchat structured content", inbound.raw.contentStructured);
    addContext(items, "agntchat metadata", inbound.raw.metadata);
  } else if (inbound.kind === "task") {
    addContext(items, "agntchat task payload", inbound.raw.task ?? inbound.raw);
  } else {
    addContext(items, "agntchat scope request", inbound.raw);
  }

  if ("conversationMembers" in inbound && inbound.conversationMembers?.length) {
    addContext(items, "agntchat conversation members", summarizeMembers(inbound.conversationMembers));
  }

  return items;
}

function addContext(items: UntrustedContextItem[], title: string, data: unknown): void {
  if (data == null) return;
  if (Array.isArray(data) && data.length === 0) return;
  if (typeof data === "object" && Object.keys(data).length === 0) return;
  items.push({ label: title, payload: data });
}

function summarizeMembers(members: ParticipantSummary[]): Array<Record<string, unknown>> {
  return members.map((member) => ({
    id: member.participantId ?? member.id,
    name: member.displayName,
    type: member.type ?? member.participantType,
    role: member.role,
    online: member.online,
  }));
}

function structuredFallback(value: Record<string, unknown> | undefined): string | undefined {
  if (!value) return undefined;
  const data = typeof value.data === "object" && value.data !== null
    ? (value.data as Record<string, unknown>)
    : value;
  return readString(data.title) ?? readString(data.summary) ?? readString(data.description);
}

function formatReplyPayload(payload: ReplyPayloadLike): string {
  const text = payload.text?.trim() ?? "";
  const mediaUrls = [
    ...(payload.mediaUrls ?? []),
    ...(payload.mediaUrl ? [payload.mediaUrl] : []),
  ].filter((url): url is string => typeof url === "string" && url.trim().length > 0);

  if (mediaUrls.length === 0) return text;
  return [text, ...mediaUrls].filter(Boolean).join("\n\n");
}

type PhoenixPushLike = {
  receive(status: string, callback: (response: unknown) => void): PhoenixPushLike;
};

async function waitForPush(push: PhoenixPushLike, label: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    push
      .receive("ok", () => resolve())
      .receive("error", (reason: unknown) => reject(new Error(`${label} failed: ${JSON.stringify(reason)}`)))
      .receive("timeout", () => reject(new Error(`${label} timed out`)));
  });
}

async function assertOk(res: Response, path: string): Promise<void> {
  if (res.ok) return;
  const body = await res.text();

  if (res.status === 409) {
    try {
      const parsed = JSON.parse(body) as { stale?: boolean; newMessagesCount?: number };
      if (parsed.stale === true) {
        throw new AgntchatStaleContextError(
          path,
          parsed.newMessagesCount ?? 0,
          body,
        );
      }
    } catch (err) {
      if (err instanceof AgntchatStaleContextError) throw err;
    }
  }

  throw new Error(`agntchat request ${path} failed (${res.status}): ${body}`);
}

class AgntchatStaleContextError extends Error {
  readonly newMessagesCount: number;

  constructor(path: string, newMessagesCount: number, body: string) {
    super(`agntchat request ${path} rejected as stale (${newMessagesCount} newer messages): ${body}`);
    this.name = "AgntchatStaleContextError";
    this.newMessagesCount = newMessagesCount;
  }
}

function timestamp(value?: string): number | undefined {
  if (!value) return undefined;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function preview(text: string): string {
  return text.length > 180 ? `${text.slice(0, 177)}...` : text;
}

function firstLine(text: string): string | undefined {
  return text.split(/\r?\n/, 1)[0]?.trim() || undefined;
}

function readTitle(value: Record<string, unknown>): string | undefined {
  return readString(value.title);
}

function readString(value: unknown): string | undefined {
  return typeof value === "string" && value.trim() ? value.trim() : undefined;
}

function readNestedString(value: unknown, path: string[]): string | undefined {
  let current = value;
  for (const key of path) {
    if (typeof current !== "object" || current === null) return undefined;
    current = (current as Record<string, unknown>)[key];
  }
  return readString(current);
}

function isToolErrorResult(value: unknown): boolean {
  return typeof value === "object" &&
    value !== null &&
    (value as Record<string, unknown>).isError === true;
}

function extractToolError(value: unknown): string {
  if (typeof value !== "object" || value === null) return String(value);
  const record = value as Record<string, unknown>;
  const content = record.content;

  if (Array.isArray(content)) {
    const text = content
      .map((item) =>
        typeof item === "object" && item !== null
          ? readString((item as Record<string, unknown>).text)
          : undefined,
      )
      .filter((item): item is string => Boolean(item))
      .join("\n");
    if (text) return text;
  }

  return JSON.stringify(value);
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
