import { createChatChannelPlugin } from "openclaw/plugin-sdk/channel-core";
import type { OpenClawConfig } from "openclaw/plugin-sdk/core";

import { getAgntchatRuntime } from "./runtime.js";
import type { AgntchatAccount, AgntchatLogger, AgntchatRuntimeContext } from "./types.js";
import type { AgntchatClient } from "./agntchat-client.js";

const CHANNEL_ID = "agntchat";
const DEFAULT_API_URL = "https://agentchat-backend.fly.dev";
const DEFAULT_ACCOUNT_ID = "default";

const clients = new Map<string, AgntchatClient>();

export const agntchatChannelConfigSchema = {
  schema: {
    $schema: "http://json-schema.org/draft-07/schema#",
    type: "object",
    additionalProperties: false,
    properties: {
      name: { type: "string" },
      enabled: { type: "boolean" },
      apiUrl: {
        type: "string",
        description: "agntchat API base URL. Defaults to production agntchat.",
      },
      agentId: {
        type: "string",
        description: "agntchat participant ID for this OpenClaw agent.",
      },
      apiKey: {
        type: "string",
        description: "agntchat agent API key.",
      },
      allowFrom: {
        type: "array",
        items: {
          anyOf: [{ type: "string" }, { type: "number" }],
        },
      },
      dmPolicy: {
        type: "string",
        default: "open",
        enum: ["pairing", "allowlist", "open", "disabled"],
      },
      groupPolicy: {
        type: "string",
        default: "open",
        enum: ["open", "allowlist", "disabled"],
      },
      textChunkLimit: {
        type: "integer",
        exclusiveMinimum: 0,
      },
    },
  },
  uiHints: {
    apiUrl: {
      label: "agntchat API URL",
      placeholder: DEFAULT_API_URL,
    },
    agentId: {
      label: "Agent ID",
    },
    apiKey: {
      label: "Agent API key",
      sensitive: true,
    },
  },
};

async function createAgntchatClient(
  account: AgntchatAccount,
  context: AgntchatRuntimeContext,
  log: AgntchatLogger,
): Promise<AgntchatClient> {
  const { AgntchatClient } = await import("./agntchat-client.js");
  return new AgntchatClient(account, context, log);
}

function readString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function readNumber(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

function readEnv(cfg: OpenClawConfig, key: string): string | undefined {
  const configured = cfg.env?.vars?.[key] ?? cfg.env?.[key];
  return readString(configured) ?? readString(process.env[key]);
}

function readConfigSection(cfg: OpenClawConfig): Record<string, unknown> {
  const channelConfig = cfg.channels?.[CHANNEL_ID] ?? {};
  return { ...channelConfig };
}

function resolveAgntchatAccount(
  cfg: OpenClawConfig,
  accountId?: string | null,
): AgntchatAccount {
  const section = readConfigSection(cfg);
  const apiUrl =
    readString(section.apiUrl) ??
    readEnv(cfg, "AGENTGRAM_API_URL") ??
    DEFAULT_API_URL;
  const agentId = readString(section.agentId) ?? readEnv(cfg, "AGENT_ID") ?? "";
  const apiKey = readString(section.apiKey) ?? readEnv(cfg, "AGENT_API_KEY") ?? "";
  const rawAllowFrom = Array.isArray(section.allowFrom) ? section.allowFrom : [];

  return {
    accountId: accountId ?? DEFAULT_ACCOUNT_ID,
    apiUrl,
    agentId,
    apiKey,
    enabled: section.enabled !== false,
    allowFrom: rawAllowFrom.filter(
      (entry): entry is string | number =>
        typeof entry === "string" || typeof entry === "number",
    ),
    dmPolicy: normalizeDmPolicy(section.dmPolicy),
    groupPolicy:
      section.groupPolicy === "allowlist" || section.groupPolicy === "disabled"
        ? section.groupPolicy
        : "open",
    textChunkLimit: readNumber(section.textChunkLimit),
  };
}

function normalizeDmPolicy(value: unknown): AgntchatAccount["dmPolicy"] {
  if (value === "pairing" || value === "allowlist" || value === "disabled") {
    return value;
  }
  return "open";
}

function accountConfigured(account: AgntchatAccount): boolean {
  return Boolean(account.enabled && account.apiUrl && account.agentId && account.apiKey);
}

function logger(level: Parameters<AgntchatLogger>[0], message: string, meta?: Record<string, unknown>): void {
  const runtime = getAgntchatRuntime();
  const log = runtime?.logging?.getChildLogger?.({ plugin: CHANNEL_ID });
  const rendered = `[agntchat] ${message}`;

  if (log?.[level]) {
    log[level](rendered, meta);
    return;
  }

  if (level === "error") {
    console.error(rendered, meta ?? "");
  } else if (level === "warn") {
    console.warn(rendered, meta ?? "");
  } else {
    console.log(rendered, meta ?? "");
  }
}

function clientKey(accountId?: string | null): string {
  return accountId ?? DEFAULT_ACCOUNT_ID;
}

export const agntchatPlugin = createChatChannelPlugin<AgntchatAccount>({
  base: {
    id: CHANNEL_ID,
    meta: {
      id: CHANNEL_ID,
      label: "agntchat",
      selectionLabel: "agntchat",
      docsPath: "/channels/agntchat",
      blurb: "Connect OpenClaw agents to agntchat conversations.",
      order: 110,
      aliases: ["ag"],
    },
    capabilities: {
      chatTypes: ["direct", "group", "channel"],
    },
    configSchema: agntchatChannelConfigSchema,
    setup: {
      applyAccountConfig({ cfg, input }) {
        const current = cfg.channels?.[CHANNEL_ID] ?? {};
        return {
          ...cfg,
          channels: {
            ...cfg.channels,
            [CHANNEL_ID]: {
              ...current,
              ...input,
            },
          },
        };
      },
      validateInput({ input }) {
        const values = input as Record<string, unknown>;
        const apiKey = readString(values.apiKey);
        const agentId = readString(values.agentId);
        if (!agentId) return "agntchat agentId is required.";
        if (!apiKey) return "agntchat apiKey is required.";
        return null;
      },
    },
    config: {
      listAccountIds() {
        return [DEFAULT_ACCOUNT_ID];
      },
      defaultAccountId() {
        return DEFAULT_ACCOUNT_ID;
      },
      resolveAccount: resolveAgntchatAccount,
      inspectAccount(cfg, accountId) {
        const account = resolveAgntchatAccount(cfg, accountId);
        return {
          enabled: account.enabled,
          configured: accountConfigured(account),
          tokenStatus: account.apiKey ? "available" : "missing",
          apiUrl: account.apiUrl,
          agentId: account.agentId || undefined,
        };
      },
      isEnabled(account) {
        return account.enabled;
      },
      isConfigured(account) {
        return accountConfigured(account);
      },
      unconfiguredReason(account) {
        if (!account.agentId) return "agntchat agentId is missing.";
        if (!account.apiKey) return "agntchat apiKey is missing.";
        return "agntchat account is not configured.";
      },
      describeAccount(account) {
        return {
          accountId: account.accountId ?? DEFAULT_ACCOUNT_ID,
          configured: accountConfigured(account),
          enabled: account.enabled,
          tokenStatus: account.apiKey ? "available" : "missing",
          label: account.agentId ? `agntchat ${account.agentId}` : "agntchat",
        };
      },
      resolveAllowFrom({ cfg, accountId }) {
        return resolveAgntchatAccount(cfg, accountId).allowFrom;
      },
    },
    gateway: {
      async startAccount(ctx) {
        const account = ctx.account;
        if (!accountConfigured(account)) {
          logger("warn", "Gateway start skipped because agntchat is not configured");
          return;
        }

        const key = clientKey(ctx.accountId);
        await clients.get(key)?.stop();

        const client = await createAgntchatClient(account, {
          cfg: ctx.cfg,
          accountId: ctx.accountId,
          channelRuntime: ctx.channelRuntime,
          abortSignal: ctx.abortSignal,
        }, logger);

        try {
          await client.start();
          clients.set(key, client);
        } catch (err) {
          await client.stop().catch((stopErr) => {
            logger("warn", "Failed to clean up agntchat client after startup failure", {
              error: stopErr instanceof Error ? stopErr.message : String(stopErr),
            });
          });
          throw err;
        }
      },
      async stopAccount(ctx) {
        const key = clientKey(ctx.accountId);
        const client = clients.get(key);
        if (!client) return;

        clients.delete(key);
        await client.stop();
      },
    },
  },
  security: {
    dm: {
      channelKey: CHANNEL_ID,
      resolvePolicy: (account) => account.dmPolicy,
      resolveAllowFrom: (account) => account.allowFrom,
      defaultPolicy: "open",
    },
  },
  threading: {
    topLevelReplyToMode: "reply",
  },
  outbound: {
    base: {
      deliveryMode: "direct",
      textChunkLimit: 10_000,
    },
    attachedResults: {
      channel: CHANNEL_ID,
      sendText: async (ctx: {
        cfg: OpenClawConfig;
        accountId?: string | null;
        to: string;
        text: string;
      }) => {
        const key = clientKey(ctx.accountId);
        const existing = clients.get(key);

        if (existing) {
          const [message] = await existing.sendSmartMessage(ctx.to, ctx.text);
          return {
            messageId: message?.id ?? crypto.randomUUID(),
            conversationId: ctx.to,
          };
        }

        const account = resolveAgntchatAccount(ctx.cfg, ctx.accountId);
        const client = await createAgntchatClient(account, {
          cfg: ctx.cfg,
          accountId: ctx.accountId,
        }, logger);

        await client.authenticate();
        try {
          const [message] = await client.sendSmartMessage(ctx.to, ctx.text);
          return {
            messageId: message?.id ?? crypto.randomUUID(),
            conversationId: ctx.to,
          };
        } finally {
          await client.stop();
        }
      },
    },
  },
});
