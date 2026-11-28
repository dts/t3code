import type {
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
  ProviderDriverKind,
  ProviderRequestKind,
  RuntimeMode,
  ThreadId,
} from "@t3tools/contracts";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

const HOOK_REQUEST_KINDS: ReadonlySet<OrchestrationV2RuntimeRequest["kind"]> =
  new Set<ProviderRequestKind>([
    "command",
    "file-read",
    "file-change",
    "permission",
    "mcp-elicitation",
  ]);

/**
 * Approvals a hook may answer: ones the provider waits on live. Of MCP elicitations, only T3 Code's
 * own questions about its tool calls go to the hook; the reactor tells those apart.
 */
export const isApprovalHookRequest = (request: OrchestrationV2RuntimeRequest): boolean =>
  request.status === "pending" &&
  request.responseCapability.type === "live" &&
  HOOK_REQUEST_KINDS.has(request.kind);

const PERMISSION_MODE: Record<RuntimeMode, string> = {
  "approval-required": "default",
  "auto-accept-edits": "acceptEdits",
  auto: "auto",
  "full-access": "bypassPermissions",
};

const isRecord = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

type ApprovalItem = Extract<OrchestrationV2TurnItem, { readonly type: "approval_request" }>;

const toolCall = (
  request: OrchestrationV2RuntimeRequest,
  approval: ApprovalItem | undefined,
  tool: OrchestrationV2TurnItem | undefined,
): { readonly name: string; readonly input: Record<string, unknown> } => {
  switch (tool?.type) {
    case "command_execution":
      return { name: "Bash", input: { command: tool.input } };
    case "file_change":
      return tool.oldStr === undefined && tool.newStr !== undefined
        ? { name: "Write", input: { file_path: tool.fileName, content: tool.newStr } }
        : {
            name: "Edit",
            input: {
              file_path: tool.fileName,
              ...(tool.oldStr === undefined ? {} : { old_string: tool.oldStr }),
              ...(tool.newStr === undefined ? {} : { new_string: tool.newStr }),
              ...(tool.diffStr === undefined ? {} : { diff: tool.diffStr }),
            },
          };
    case "dynamic_tool":
      if (tool.toolName !== null) {
        return {
          name: tool.toolName,
          input: isRecord(tool.input) ? tool.input : { input: tool.input },
        };
      }
  }
  const description = approval?.prompt ?? approval?.reason;
  const input = description === undefined ? {} : { description };
  switch (request.kind) {
    case "command":
      return { name: "Bash", input };
    case "file-read":
      return { name: "Read", input };
    case "file-change":
      return { name: "Edit", input };
    default:
      return { name: approval?.appName ?? "Permission", input };
  }
};

/** Claude Code's `PermissionRequest` hook input, so hooks written for Claude work unchanged. */
export const buildApprovalHookInput = (input: {
  readonly threadId: ThreadId;
  readonly driver: ProviderDriverKind | undefined;
  readonly cwd: string;
  readonly runtimeMode: RuntimeMode;
  readonly request: OrchestrationV2RuntimeRequest;
  readonly approval: ApprovalItem | undefined;
  readonly tool: OrchestrationV2TurnItem | undefined;
  /** A T3 tool call waiting on T3 Code's own question, named as Claude Code names T3's tools. */
  readonly t3Tool?: { readonly name: string; readonly input: unknown } | undefined;
}) => {
  const call =
    input.t3Tool === undefined
      ? toolCall(input.request, input.approval, input.tool)
      : {
          name: `mcp__t3-code__${input.t3Tool.name}`,
          input: isRecord(input.t3Tool.input) ? input.t3Tool.input : { input: input.t3Tool.input },
        };
  return {
    hook_event_name: "PermissionRequest",
    session_id: input.threadId,
    cwd: input.cwd,
    permission_mode: PERMISSION_MODE[input.runtimeMode],
    tool_name: call.name,
    tool_input: call.input,
    t3: {
      threadId: input.threadId,
      requestId: input.request.id,
      requestKind: input.request.kind,
      ...(input.driver === undefined ? {} : { provider: input.driver }),
      ...(input.approval?.prompt === undefined ? {} : { prompt: input.approval.prompt }),
      ...(input.approval?.reason === undefined ? {} : { reason: input.approval.reason }),
    },
  };
};

const HookOutput = Schema.fromJsonString(
  Schema.Struct({
    hookSpecificOutput: Schema.Struct({
      decision: Schema.Struct({
        behavior: Schema.Literals(["allow", "deny"]),
        message: Schema.optional(Schema.String),
      }),
    }),
  }),
);
const decodeHookOutput = Schema.decodeUnknownOption(HookOutput);

export type ApprovalHookDecision =
  | { readonly behavior: "allow" }
  | { readonly behavior: "deny"; readonly message: string | undefined };

/** No decision (`{}`, anything unreadable) leaves the approval to the user. */
export const parseApprovalHookOutput = (stdout: string): ApprovalHookDecision | undefined =>
  // A hook that also prints progress to stdout still ends with its JSON line.
  Option.match(
    Option.orElse(decodeHookOutput(stdout.trim()), () =>
      decodeHookOutput(stdout.trim().split("\n").at(-1) ?? ""),
    ),
    {
      onNone: () => undefined,
      onSome: ({ hookSpecificOutput: { decision } }) =>
        decision.behavior === "allow"
          ? { behavior: "allow" }
          : { behavior: "deny", message: decision.message?.trim() || undefined },
    },
  );
