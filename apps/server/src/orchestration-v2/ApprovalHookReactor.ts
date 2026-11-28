import {
  CommandId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2RuntimeRequest,
  type ThreadId,
} from "@t3tools/contracts";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ProcessRunner from "../processRunner.ts";
import { forkParked } from "../serverActivation.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import {
  buildApprovalHookInput,
  isApprovalHookRequest,
  parseApprovalHookOutput,
} from "./ApprovalHook.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const MAX_HOOK_OUTPUT_BYTES = 64 * 1024;
const encodeHookInput = Schema.encodeUnknownEffect(Schema.fromJsonString(Schema.Unknown));

export class ApprovalHookReactor extends Context.Service<
  ApprovalHookReactor,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
    readonly handle: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>;
    /** Waits for every hook run in flight. */
    readonly drain: Effect.Effect<void>;
  }
>()("t3/orchestration-v2/ApprovalHookReactor") {}

const shellInvocation = (platform: NodeJS.Platform, command: string) =>
  platform === "win32"
    ? { command: "cmd.exe", args: ["/d", "/s", "/c", command] }
    : { command: "/bin/sh", args: ["-c", command] };

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* ServerSettingsService;
  const processes = yield* ProcessRunner.ProcessRunner;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const running = yield* FiberMap.make<string, void, never>();
  // One hook run per approval, even when the hook gave no decision and the request is re-sent.
  const asked = new Set<string>();

  const ask = Effect.fn("ApprovalHookReactor.ask")(function* (
    threadId: ThreadId,
    request: OrchestrationV2RuntimeRequest,
    hook: { readonly command: string; readonly timeoutSeconds: number },
  ) {
    const context = yield* projections.getRuntimeResponseContext(threadId, request.id);
    if (context.request === undefined || !isApprovalHookRequest(context.request)) return;
    const approval = context.item?.type === "approval_request" ? context.item : undefined;
    const t3Tool =
      context.request.kind === "mcp-elicitation" && approval?.prompt !== undefined
        ? (yield* mcpSessions.findApprovalRequest(threadId, approval.prompt))?.tool
        : undefined;
    // Another MCP server's question is for the person; so is one of T3's that names no tool call.
    if (context.request.kind === "mcp-elicitation" && t3Tool === undefined) return;
    const thread = yield* projections.getThread(threadId);
    const runId = context.node?.runId ?? null;
    const runItems =
      runId === null
        ? []
        : (yield* projections.getThreadRecords(threadId, ["turnItems"], { turnItemRunId: runId }))
            .turnItems;
    const toolNativeId = approval?.nativeItemRef?.nativeId;
    const tool = runItems.find(
      (item) =>
        item.type !== "approval_request" &&
        item.type !== "user_input_request" &&
        ((context.node?.parentNodeId != null && item.nodeId === context.node.parentNodeId) ||
          (toolNativeId !== undefined && item.nativeItemRef?.nativeId === toolNativeId)),
    );
    const input = buildApprovalHookInput({
      threadId,
      driver: context.session?.driver,
      cwd: context.session?.cwd ?? thread.worktreePath ?? process.cwd(),
      runtimeMode: thread.runtimeMode,
      request: context.request,
      approval,
      tool,
      t3Tool,
    });
    const result = yield* processes.run({
      ...shellInvocation(yield* HostProcess.Platform, hook.command),
      cwd: input.cwd,
      stdin: yield* encodeHookInput(input),
      timeout: Duration.seconds(hook.timeoutSeconds),
      timeoutBehavior: "timedOutResult",
      maxOutputBytes: MAX_HOOK_OUTPUT_BYTES,
      outputMode: "truncate",
    });
    if (result.timedOut || result.code !== 0) {
      yield* Effect.logWarning("approval hook gave no decision", {
        threadId,
        requestId: request.id,
        timedOut: result.timedOut,
        exitCode: result.code,
        stderr: result.stderr.slice(-2000),
      });
      return;
    }
    const decision = parseApprovalHookOutput(result.stdout);
    if (decision === undefined) return;
    const supportsFeedback =
      context.request.responseCapability.type === "live" &&
      context.request.responseCapability.supportsFeedback === true;
    yield* engine
      .dispatch({
        type: "runtime-request.respond",
        commandId: CommandId.make(`server:approval-hook:${threadId}:${request.id}`),
        threadId,
        requestId: request.id,
        decision: decision.behavior === "allow" ? "accept" : "decline",
        ...(decision.behavior === "deny" && decision.message !== undefined && supportsFeedback
          ? { feedback: `Denied by approval hook: ${decision.message}` }
          : {}),
      })
      .pipe(
        // The user may have answered while the hook ran; theirs stands.
        Effect.catchCause((cause) =>
          Effect.logDebug("approval hook decision was not applied", {
            threadId,
            requestId: request.id,
            cause,
          }),
        ),
      );
  });

  const handle: ApprovalHookReactor["Service"]["handle"] = Effect.fnUntraced(
    function* (event) {
      if (event.type !== "runtime-request.updated") return;
      const request = event.payload;
      const key = `${event.threadId}:${request.id}`;
      if (!isApprovalHookRequest(request)) {
        asked.delete(key);
        yield* FiberMap.remove(running, key);
        return;
      }
      if (asked.has(key)) return;
      const hook = (yield* settings.getSettings).approvalHook;
      if (hook === undefined) return;
      asked.add(key);
      yield* FiberMap.run(
        running,
        key,
        ask(event.threadId, request, hook).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("approval hook failed", {
              threadId: event.threadId,
              requestId: request.id,
              cause,
            }),
          ),
        ),
      );
    },
    (effect, event) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("reacting to an approval for the approval hook failed", {
            threadId: event.threadId,
            cause,
          }),
        ),
      ),
  );

  const start: ApprovalHookReactor["Service"]["start"] = Effect.fn("ApprovalHookReactor.start")(
    function* () {
      yield* forkParked(
        Stream.runForEach(engine.streamDomainEvents, handle).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("approval hook event stream failed", { cause }),
          ),
        ),
      );
    },
  );

  return {
    start,
    handle,
    drain: FiberMap.awaitEmpty(running),
  } satisfies ApprovalHookReactor["Service"];
});

export const layer = Layer.effect(ApprovalHookReactor, make);
