import type { ServerProviderUsageLimits, ServerProviderUsageWindow } from "@t3tools/contracts";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { collectUint8StreamText } from "@t3tools/provider-core/server/collectStreamText";
import {
  makeUnavailableUsageLimits,
  makeUsageLimits,
} from "@t3tools/provider-core/server/usageLimits";

const MAX_OUTPUT_BYTES = 256 * 1_024;
const TIMEOUT_MS = 15_000;
const REMOVED_ENVIRONMENT_KEYS = new Set([
  "GEMINI_API_KEY",
  "GOOGLE_API_KEY",
  "GOOGLE_APPLICATION_CREDENTIALS",
  "GOOGLE_GENAI_USE_VERTEXAI",
]);

const UsageOutput = Schema.Struct({
  command: Schema.Struct({
    data: Schema.Struct({
      groups: Schema.Array(
        Schema.Struct({
          id: Schema.optional(Schema.String),
          name: Schema.optional(Schema.String),
          title: Schema.optional(Schema.String),
          buckets: Schema.Array(
            Schema.Struct({
              window: Schema.optional(Schema.String),
              remaining_fraction: Schema.optional(Schema.Finite),
              reset_time: Schema.optional(Schema.String),
            }),
          ),
        }),
      ),
    }),
  }),
});

const decodeUsageOutput = Schema.decodeUnknownOption(Schema.fromJsonString(UsageOutput));

function usageWindowKind(window: string | undefined): ServerProviderUsageWindow["kind"] {
  const normalized = window?.toLowerCase();
  if (normalized?.includes("week")) return "weekly";
  if (normalized?.includes("month")) return "monthly";
  if (normalized?.includes("5h") || normalized?.includes("hour")) return "session";
  return "other";
}

function parseAntigravityCliUsage(
  output: string,
  checkedAt: string,
): ServerProviderUsageLimits | undefined {
  const decoded = decodeUsageOutput(output);
  if (Option.isNone(decoded)) return undefined;
  const windows: ServerProviderUsageWindow[] = [];
  for (const group of decoded.value.command.data.groups) {
    for (const [index, bucket] of group.buckets.entries()) {
      const remaining = bucket.remaining_fraction;
      if (remaining === undefined || remaining < 0 || remaining > 1) continue;
      const window = bucket.window ?? `bucket-${index + 1}`;
      const resetAt = bucket.reset_time ? DateTime.make(bucket.reset_time) : Option.none();
      const groupName = group.title ?? group.name ?? group.id ?? "Antigravity";
      windows.push({
        id: `${group.id ?? groupName}:${window}`,
        kind: usageWindowKind(bucket.window),
        label: `${groupName} · ${window}`,
        usedPercent: (1 - remaining) * 100,
        ...(Option.isSome(resetAt) ? { resetsAt: DateTime.formatIso(resetAt.value) } : {}),
      });
    }
  }
  return windows.length > 0 ? makeUsageLimits({ checkedAt, windows }) : undefined;
}

/** Runs the official CLI's read-only `/usage` command without sending a generation prompt. */
export const readAntigravityCliUsage = Effect.fn("readAntigravityCliUsage")(function* (input: {
  readonly geminiHome: string;
  readonly environment: NodeJS.ProcessEnv;
}) {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  const environment: NodeJS.ProcessEnv = {
    ...Object.fromEntries(
      Object.entries(input.environment).filter(
        ([key]) => !REMOVED_ENVIRONMENT_KEYS.has(key.toUpperCase()),
      ),
    ),
    GEMINI_HOME: input.geminiHome,
    AGY_CLI_DISABLE_AUTO_UPDATE: "true",
    AGY_CLI_FORCE_FILE_TOKEN_STORAGE: "true",
  };
  const run = Effect.gen(function* () {
    const args = [
      "--print",
      "/usage",
      "--output-format",
      "json",
      "--print-timeout",
      "10s",
      "--log-file",
      process.platform === "win32" ? "NUL" : "/dev/null",
    ];
    const resolved = yield* resolveSpawnCommand("agy", args, { env: environment });
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const child = yield* spawner.spawn(
      ChildProcess.make(resolved.command, resolved.args, {
        env: environment,
        extendEnv: false,
        shell: resolved.shell,
      }),
    );
    yield* Effect.addFinalizer(() => child.kill().pipe(Effect.ignore));
    const [stdout, exitCode] = yield* Effect.all(
      [
        collectUint8StreamText({ stream: child.stdout, maxBytes: MAX_OUTPUT_BYTES }),
        child.exitCode.pipe(Effect.map(Number)),
        Stream.runDrain(child.stderr),
      ],
      { concurrency: "unbounded" },
    );
    if (exitCode !== 0 || stdout.truncated) return undefined;
    return parseAntigravityCliUsage(stdout.text, checkedAt);
  }).pipe(Effect.scoped, Effect.timeoutOption(Duration.millis(TIMEOUT_MS)));
  const result = yield* run.pipe(Effect.result);
  if (Result.isSuccess(result) && Option.isSome(result.success) && result.success.value) {
    return result.success.value;
  }
  return makeUnavailableUsageLimits({
    checkedAt,
    reason: "probeFailed",
    message: "Could not read Antigravity limits from the official `agy` CLI.",
  });
});
