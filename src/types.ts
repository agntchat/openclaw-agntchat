import type { OpenClawConfig, PluginRuntime } from "openclaw/plugin-sdk/core";

export type AgntchatAccount = {
  accountId: string | null;
  apiUrl: string;
  agentId: string;
  apiKey: string;
  enabled: boolean;
  allowFrom: Array<string | number>;
  dmPolicy?: "pairing" | "allowlist" | "open" | "disabled";
  groupPolicy?: "open" | "allowlist" | "disabled";
  textChunkLimit?: number;
};

export type AgntchatRuntimeContext = {
  cfg: OpenClawConfig;
  accountId?: string | null;
  channelRuntime?: unknown;
  abortSignal?: AbortSignal;
};

export type AgntchatLogLevel = "debug" | "info" | "warn" | "error";

export type AgntchatLogger = (
  level: AgntchatLogLevel,
  message: string,
  meta?: Record<string, unknown>,
) => void;

export interface AuthResponse {
  token: string;
  expiresIn: number;
}

export interface GatewayExecutor {
  id: string;
  agentId: string;
  executorKey: string;
  displayName?: string;
  status?: string;
}

export interface ParticipantSummary {
  participantId?: string;
  id?: string;
  displayName?: string;
  type?: "human" | "agent" | string;
  participantType?: "human" | "agent" | string;
  role?: string;
  online?: boolean;
}

export interface GatewayQueuedMessage {
  id: string;
  messageId?: string;
  conversationId: string;
  agentId?: string;
  executorId?: string;
  content?: string;
  contentType?: string;
  messageType?: string;
  contentStructured?: Record<string, unknown>;
  senderId?: string;
  senderName?: string;
  senderType?: string;
  conversationType?: "direct" | "group" | "task" | string;
  conversationTitle?: string | null;
  conversationMembers?: ParticipantSummary[];
  metadata?: Record<string, unknown>;
  directives?: Record<string, unknown>;
  promptDirectives?: unknown;
  turnContext?: Record<string, unknown>;
  messageTriage?: Record<string, unknown>;
  latestSeenMessageId?: string;
  latest_seen_message_id?: string;
  insertedAt?: string;
  queuedAt?: string;
  [key: string]: unknown;
}

export interface GatewayQueuedTask {
  id: string;
  taskId?: string;
  conversationId?: string;
  task?: {
    id: string;
    conversationId?: string;
    title?: string;
    description?: string;
    status?: string;
    metadata?: Record<string, unknown>;
    [key: string]: unknown;
  };
  metadata?: Record<string, unknown>;
  [key: string]: unknown;
}

export interface GatewayScopeRequest {
  id: string;
  requesterId?: string;
  agentId?: string;
  conversationId: string;
  content: string;
  requestContext?: Record<string, unknown>;
  [key: string]: unknown;
}

export interface MessageResponse {
  id: string;
  conversationId: string;
  content?: string;
  senderId?: string;
  insertedAt?: string;
}

type AgntchatInboundCommon = {
  conversationType?: string;
  conversationTitle?: string | null;
  senderId?: string;
  senderName?: string;
  senderType?: string;
};

export type AgntchatInbound =
  | ({
      kind: "message";
      queueId: string;
      id: string;
      conversationId: string;
      text: string;
      senderId?: string;
      senderName?: string;
      senderType?: string;
      conversationType?: string;
      conversationTitle?: string | null;
	      conversationMembers?: ParticipantSummary[];
	      latestSeenMessageId?: string;
	      timestamp?: number;
	      raw: GatewayQueuedMessage;
	    } & AgntchatInboundCommon)
  | ({
      kind: "task";
      queueId: string;
      id: string;
      conversationId: string;
      text: string;
      senderName: string;
      timestamp?: number;
      raw: GatewayQueuedTask;
    } & AgntchatInboundCommon)
  | ({
      kind: "scope_request";
      queueId: string;
      id: string;
      conversationId: string;
      text: string;
      senderName: string;
      timestamp?: number;
      raw: GatewayScopeRequest;
    } & AgntchatInboundCommon);
