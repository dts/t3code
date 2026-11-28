import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  EventId,
  NodeId,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ServerCommand,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { assert, describe, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ChildProcessSpawner } from "effect/process";

import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";

import * as ProcessRunner from "../processRunner.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as ApprovalHookReactor from "./ApprovalHookReactor.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const now = DateTime.makeUnsafe("2026-11-26T00:00:00.000Z");
const threadId = ThreadId.make("thread:approval-hook");
const runId = RunId.make("run:approval-hook");
const toolNodeId = NodeId.make("node:tool");
const instanceId = ProviderInstanceId.make("codex");
const cwd = process.cwd();

const thread: OrchestrationV2AppThread = {
  id: threadId,
  projectId: ProjectId.make("project:approval-hook"),
  title: "Hook",
  providerInstanceId: instanceId,
  modelSelection: { instanceId, model: "test" },
  runtimeMode: "approval-required",
  interactionMode: "default",
  branch: null,
  worktreePath: cwd,
  activeProviderThreadId: null,
  lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
  forkedFrom: null,
  createdBy: "user",
  creationSource: "web",
  createdAt: now,
  updatedAt: now,
  archivedAt: null,
  settledOverride: null,
  settledAt: null,
  lastVisitedAt: null,
  deletedAt: null,
};
const request: OrchestrationV2RuntimeRequest = {
  id: RuntimeRequestId.make("request:approval-hook"),
  nodeId: NodeId.make("node:approval"),
  providerTurnId: null,
  nativeRequestRef: null,
  kind: "command",
  status: "pending",
  responseCapability: {
    type: "live",
    providerSessionId: ProviderSessionId.make("session:approval-hook"),
    supportsFeedback: true,
  },
  createdAt: now,
  resolvedAt: null,
};
const itemBase = {
  threadId,
  runId,
  providerThreadId: null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  status: "running" as const,
  title: null,
  startedAt: now,
  completedAt: null,
  updatedAt: now,
};
const commandItem = {
  ...itemBase,
  id: TurnItemId.make("item:command"),
  nodeId: toolNodeId,
  ordinal: 1,
  type: "command_execution" as const,
  input: "rm -rf build",
};
const approvalItem = {
  ...itemBase,
  id: TurnItemId.make("item:approval"),
  nodeId: request.nodeId,
  ordinal: 2,
  type: "approval_request" as const,
  requestId: request.id,
  requestKind: "command" as const,
  prompt: "Run rm -rf build?",
};

const requestEvent = (payload: OrchestrationV2RuntimeRequest): OrchestrationV2DomainEvent => ({
  id: EventId.make(`event:${payload.status}`),
  type: "runtime-request.updated",
  threadId,
  runId,
  nodeId: payload.nodeId,
  occurredAt: now,
  payload,
});

const allow = `'{"hookSpecificOutput":{"decision":{"behavior":"allow"}}}'`;

const reactorLayer = (options: {
  readonly command?: string;
  readonly processes?: Layer.Layer<ProcessRunner.ProcessRunner>;
  readonly dispatched: Array<OrchestrationV2ServerCommand>;
  readonly current: () => OrchestrationV2RuntimeRequest;
}) =>
  ApprovalHookReactor.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(Orchestrator.OrchestratorV2)({
          dispatch: (command) =>
            Effect.sync(() => {
              options.dispatched.push(command);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
        Layer.mock(ProjectionStore.ProjectionStoreV2)({
          getRuntimeResponseContext: () =>
            Effect.succeed({
              request: options.current(),
              node: {
                id: request.nodeId,
                threadId,
                runId,
                parentNodeId: toolNodeId,
                rootNodeId: NodeId.make("node:root"),
                kind: "approval_request",
                status: "waiting",
                countsForRun: false,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                runtimeRequestId: request.id,
                checkpointScopeId: null,
                startedAt: now,
                completedAt: null,
              },
              item: approvalItem,
              session: undefined,
            }),
          getThread: () => Effect.succeed(thread),
          getThreadRecords: () =>
            Effect.succeed({ thread, turnItems: [commandItem, approvalItem] } as never),
        }),
        ServerSettingsService.layerTest(
          options.command === undefined
            ? {}
            : { approvalHook: { command: options.command, timeoutSeconds: 30 } },
        ),
        options.processes ?? ProcessRunner.layer.pipe(Layer.provide(NodeServices.layer)),
      ),
    ),
    Layer.provideMerge(McpProviderSessions.layer),
  );

const run = <A, E>(
  options: {
    readonly command?: string;
    readonly processes?: Layer.Layer<ProcessRunner.ProcessRunner>;
    readonly request?: OrchestrationV2RuntimeRequest;
  },
  body: (input: {
    readonly reactor: ApprovalHookReactor.ApprovalHookReactor["Service"];
    readonly sessions: McpProviderSessions.McpProviderSessions["Service"];
    readonly dispatched: Array<OrchestrationV2ServerCommand>;
    readonly resolve: () => OrchestrationV2RuntimeRequest;
  }) => Effect.Effect<A, E>,
) => {
  const dispatched: Array<OrchestrationV2ServerCommand> = [];
  let current = options.request ?? request;
  const resolve = () => {
    current = { ...current, status: "resolved", resolvedAt: now };
    return current;
  };
  return Effect.gen(function* () {
    const reactor = yield* ApprovalHookReactor.ApprovalHookReactor;
    const sessions = yield* McpProviderSessions.McpProviderSessions;
    return yield* body({ reactor, sessions, dispatched, resolve });
  }).pipe(
    Effect.provide(reactorLayer({ ...options, dispatched, current: () => current })),
    Effect.scoped,
  );
};

describe("ApprovalHookReactor", () => {
  it.effect("approves when the hook allows, given Claude's PermissionRequest input", () =>
    // The hook allows only the payload and folder it expects, so a wrong input leaves no decision.
    run(
      {
        command: `input=$(cat); [ "$PWD" = '${cwd}' ] || exit 1; case "$input" in *'"hook_event_name":"PermissionRequest"'*'"permission_mode":"default","tool_name":"Bash","tool_input":{"command":"rm -rf build"}'*) printf %s ${allow};; esac`,
      },
      ({ reactor, dispatched }) =>
        Effect.gen(function* () {
          yield* reactor.handle(requestEvent(request));
          yield* reactor.drain;
          assert.deepStrictEqual(dispatched, [
            {
              type: "runtime-request.respond",
              commandId: dispatched[0]!.commandId,
              threadId,
              requestId: request.id,
              decision: "accept",
            },
          ]);
        }),
    ),
  );

  it.effect("declines with the hook's reason when it denies", () =>
    run(
      {
        command: `printf %s '{"hookSpecificOutput":{"decision":{"behavior":"deny","message":"No deletes"}}}'`,
      },
      ({ reactor, dispatched }) =>
        Effect.gen(function* () {
          yield* reactor.handle(requestEvent(request));
          yield* reactor.drain;
          assert.lengthOf(dispatched, 1);
          assert.deepInclude(dispatched[0], {
            decision: "decline",
            feedback: "Denied by approval hook: No deletes",
          });
        }),
    ),
  );

  it.effect.each([
    { name: "answers {}", command: "printf '{}'" },
    { name: "fails", command: `printf %s ${allow}; exit 1` },
  ])("leaves the approval to the user when the hook $name", ({ command }) =>
    run({ command }, ({ reactor, dispatched }) =>
      Effect.gen(function* () {
        yield* reactor.handle(requestEvent(request));
        yield* reactor.drain;
        assert.deepStrictEqual(dispatched, []);
      }),
    ),
  );

  it.effect(
    "asks the hook about T3's own question by its MCP tool name, and no other MCP's",
    () => {
      const elicitation: OrchestrationV2RuntimeRequest = { ...request, kind: "mcp-elicitation" };
      return Effect.gen(function* () {
        for (const recorded of [true, false]) {
          yield* run(
            {
              request: elicitation,
              command: `case "$(cat)" in *'"tool_name":"mcp__t3-code__t3_project_create","tool_input":{"title":"repo"}'*) printf %s ${allow};; esac`,
            },
            ({ reactor, sessions, dispatched }) =>
              Effect.gen(function* () {
                if (recorded) {
                  yield* sessions.recordApprovalRequest(threadId, {
                    message: approvalItem.prompt,
                    tool: { name: "t3_project_create", input: { title: "repo" } },
                  });
                }
                yield* reactor.handle(requestEvent(elicitation));
                yield* reactor.drain;
                assert.deepStrictEqual(
                  dispatched.map(
                    (command) => command.type === "runtime-request.respond" && command.decision,
                  ),
                  recorded ? ["accept"] : [],
                );
              }),
          );
        }
      });
    },
  );

  it.effect("runs nothing without a configured hook, and asks a hook once per approval", () =>
    Effect.gen(function* () {
      let runs = 0;
      const counting = Layer.mock(ProcessRunner.ProcessRunner)({
        run: () =>
          Effect.sync(() => {
            runs += 1;
            return {
              stdout: "{}",
              stderr: "",
              code: ChildProcessSpawner.ExitCode(0),
              timedOut: false,
              stdoutTruncated: false,
              stderrTruncated: false,
              stdoutInvalidUtf8: false,
              stderrInvalidUtf8: false,
            };
          }),
      });
      yield* run({ processes: counting }, ({ reactor }) =>
        Effect.gen(function* () {
          yield* reactor.handle(requestEvent(request));
          yield* reactor.drain;
        }),
      );
      assert.strictEqual(runs, 0);
      yield* run({ command: "true", processes: counting }, ({ reactor }) =>
        Effect.gen(function* () {
          yield* reactor.handle(requestEvent(request));
          yield* reactor.drain;
          yield* reactor.handle(requestEvent(request));
          yield* reactor.drain;
        }),
      );
      assert.strictEqual(runs, 1);
    }),
  );

  it.effect("stops the hook when the user answers first", () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const stopped = yield* Deferred.make<void>();
      const hanging = Layer.mock(ProcessRunner.ProcessRunner)({
        run: () =>
          Deferred.succeed(started, undefined).pipe(
            Effect.andThen(Effect.never),
            Effect.onInterrupt(() => Deferred.succeed(stopped, undefined)),
          ),
      });
      yield* run({ command: "sleep 60", processes: hanging }, ({ reactor, dispatched, resolve }) =>
        Effect.gen(function* () {
          yield* reactor.handle(requestEvent(request));
          yield* Deferred.await(started);
          yield* reactor.handle(requestEvent(resolve()));
          yield* Deferred.await(stopped);
          yield* reactor.drain;
          assert.deepStrictEqual(dispatched, []);
        }),
      );
    }),
  );
});
