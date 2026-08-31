/**
 * Ambient types for `openclaw/plugin-sdk/keyed-async-queue`.
 *
 * As of OpenClaw 2026.8.1 this subpath ships JavaScript but no declarations —
 * its entry in the package's export map has a `default` and no `types`, unlike
 * every other `plugin-sdk/*` path this plugin imports. Without this file the
 * import resolves to `any`, which silently un-types `workQueue` and everything
 * downstream of it (TS7016, plus a cascading TS7006 on the enqueue callback).
 *
 * Written against the shipped implementation, not guessed. Re-check it on the
 * next OpenClaw upgrade: if upstream starts shipping `keyed-async-queue.d.ts`,
 * delete this file rather than letting two definitions drift apart.
 *
 * Mirrors the existing `phoenix.d.ts` pattern for untyped dependencies.
 */
declare module "openclaw/plugin-sdk/keyed-async-queue" {
  /** Called around a task's lifecycle; both hooks are optional. */
  export interface KeyedAsyncQueueHooks {
    onEnqueue?: () => void;
    onSettle?: () => void;
  }

  /**
   * Serializes async work per key while letting unrelated keys run
   * concurrently. A rejected task does not poison its key — the next task on
   * that key still runs.
   */
  export class KeyedAsyncQueue {
    enqueue<T>(
      key: string,
      task: () => Promise<T>,
      hooks?: KeyedAsyncQueueHooks
    ): Promise<T>;
  }

  export function enqueueKeyedTask<T>(params: {
    tails: Map<string, Promise<void>>;
    key: string;
    task: () => Promise<T>;
    hooks?: KeyedAsyncQueueHooks;
  }): Promise<T>;
}
