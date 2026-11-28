import {
  NodeId,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2TurnItem,
  ProviderDriverKind,
  ProviderSessionId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { assert, describe, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";

import {
  buildApprovalHookInput,
  isApprovalHookRequest,
  parseApprovalHookOutput,
} from "./ApprovalHook.ts";

const now = DateTime.makeUnsafe("2026-11-26T00:00:00.000Z");
const threadId = ThreadId.make("thread:hook");
const request: OrchestrationV2RuntimeRequest = {
  id: RuntimeRequestId.make("request:hook"),
  nodeId: NodeId.make("node:approval"),
  providerTurnId: null,
  nativeRequestRef: null,
  kind: "command",
  status: "pending",
  responseCapability: {
    type: "live",
    providerSessionId: ProviderSessionId.make("session:hook"),
    supportsFeedback: true,
  },
  createdAt: now,
  resolvedAt: null,
};
const itemBase = {
  threadId,
  runId: null,
  nodeId: null,
  providerThreadId: null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  ordinal: 1,
  status: "running" as const,
  title: null,
  startedAt: now,
  completedAt: null,
  updatedAt: now,
};
const approval = {
  ...itemBase,
  id: TurnItemId.make("item:approval"),
  type: "approval_request" as const,
  requestId: request.id,
  requestKind: "command" as const,
  prompt: "Run rm -rf build?",
};

const build = (tool: OrchestrationV2TurnItem | undefined, kind = request.kind) =>
  buildApprovalHookInput({
    threadId,
    driver: ProviderDriverKind.make("codex"),
    cwd: "/repo",
    runtimeMode: "approval-required",
    request: { ...request, kind },
    approval,
    tool,
  });

describe("approval hook input", () => {
  it("sends a command as Claude's Bash tool", () => {
    const input = build({
      ...itemBase,
      id: TurnItemId.make("item:command"),
      type: "command_execution",
      input: "rm -rf build",
    });
    assert.deepStrictEqual(input, {
      hook_event_name: "PermissionRequest",
      session_id: threadId,
      cwd: "/repo",
      permission_mode: "default",
      tool_name: "Bash",
      tool_input: { command: "rm -rf build" },
      t3: {
        threadId,
        requestId: request.id,
        requestKind: "command",
        provider: ProviderDriverKind.make("codex"),
        prompt: "Run rm -rf build?",
      },
    });
  });

  it("sends file changes as Edit, or Write for new content", () => {
    const edit = build(
      {
        ...itemBase,
        id: TurnItemId.make("item:edit"),
        type: "file_change",
        fileName: "src/a.ts",
        oldStr: "a",
        newStr: "b",
      },
      "file-change",
    );
    assert.strictEqual(edit.tool_name, "Edit");
    assert.deepStrictEqual(edit.tool_input, {
      file_path: "src/a.ts",
      old_string: "a",
      new_string: "b",
    });
    const write = build(
      {
        ...itemBase,
        id: TurnItemId.make("item:write"),
        type: "file_change",
        fileName: "src/new.ts",
        newStr: "export {}",
      },
      "file-change",
    );
    assert.strictEqual(write.tool_name, "Write");
    assert.deepStrictEqual(write.tool_input, { file_path: "src/new.ts", content: "export {}" });
  });

  it("passes other tools through by name", () => {
    const input = build(
      {
        ...itemBase,
        id: TurnItemId.make("item:mcp"),
        type: "dynamic_tool",
        toolName: "mcp__github__create_issue",
        input: { title: "x" },
      },
      "permission",
    );
    assert.strictEqual(input.tool_name, "mcp__github__create_issue");
    assert.deepStrictEqual(input.tool_input, { title: "x" });
  });

  it("falls back to the approval prompt without a tool item", () => {
    const input = build(undefined);
    assert.strictEqual(input.tool_name, "Bash");
    assert.deepStrictEqual(input.tool_input, { description: "Run rm -rf build?" });
  });

  it("names a T3 tool call by its MCP tool name", () => {
    const input = buildApprovalHookInput({
      threadId,
      driver: ProviderDriverKind.make("claude"),
      cwd: "/repo",
      runtimeMode: "approval-required",
      request: { ...request, kind: "mcp-elicitation" },
      approval,
      tool: undefined,
      t3Tool: { name: "t3_project_create", input: { workspaceRoot: "/repo", title: "repo" } },
    });
    assert.strictEqual(input.tool_name, "mcp__t3-code__t3_project_create");
    assert.deepStrictEqual(input.tool_input, { workspaceRoot: "/repo", title: "repo" });
  });

  it("skips questions and requests nothing waits on", () => {
    assert.isTrue(isApprovalHookRequest(request));
    assert.isTrue(isApprovalHookRequest({ ...request, kind: "mcp-elicitation" }));
    assert.isFalse(isApprovalHookRequest({ ...request, kind: "user_input" }));
    assert.isFalse(isApprovalHookRequest({ ...request, status: "resolved" }));
    assert.isFalse(
      isApprovalHookRequest({
        ...request,
        responseCapability: { type: "not_resumable", reason: "gone" },
      }),
    );
  });
});

describe("approval hook output", () => {
  it("reads Claude PermissionRequest decisions", () => {
    assert.deepStrictEqual(
      parseApprovalHookOutput('{"hookSpecificOutput":{"decision":{"behavior":"allow"}}}\n'),
      { behavior: "allow" },
    );
    assert.deepStrictEqual(
      parseApprovalHookOutput(
        'checking\n{"hookSpecificOutput":{"hookEventName":"PermissionRequest","decision":{"behavior":"deny","message":"No secrets"}}}',
      ),
      { behavior: "deny", message: "No secrets" },
    );
  });

  it("leaves anything else to the user", () => {
    assert.isUndefined(parseApprovalHookOutput("{}"));
    assert.isUndefined(parseApprovalHookOutput(""));
    assert.isUndefined(parseApprovalHookOutput("not json"));
    assert.isUndefined(
      parseApprovalHookOutput('{"hookSpecificOutput":{"decision":{"behavior":"ask"}}}'),
    );
  });
});
