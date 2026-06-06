# Claw Remote Executor — codex fork design (F1)

**What:** make this codex fork forward all tool *execution* (shell, apply_patch,
unified_exec, command/exec) to claw-workspace's **Executor** (the "hands") over
claw's Executor protocol, instead of running them locally under bwrap/landlock/
seatbelt. The codex `app-server` stays the "brain" (LLM + auth.json); the data
and the actual file/process ops live on the executor. This is claw-workspace
Pattern-2 for the codex engine.

Gated by env var **`CLAW_EXECUTOR_URL`**. Unset ⇒ stock codex (local sandbox) —
zero behavior change, clean rollback/coexistence.

## Why a fork (not config)

codex 0.134 / HEAD has a remote abstraction (`exec-server` crate:
`RemoteProcess`/`RemoteFileSystem`, switched by `CODEX_EXEC_SERVER_URL`) but the
`shell` and `apply_patch` tools **bypass it** — they go through
`core/src/sandboxing::execute_env` to a *local* sandboxed spawn. Empirically
(claw P1 spike, 5 live app-server turns) shell→local bwrap, apply_patch→local fs,
the exec-server got 0 connections, and `apply_patch` has **no feature flag to
disable** (`codex features list`). So routing tools remotely requires changing
codex itself. Boss decision 2026-06-07: fork, base = HEAD, protocol = claw's own
Executor protocol (one `claw-executor` serves claude+hermes+codex).

## The seam (verified against codex-rs HEAD cca36c568)

**Single execution chokepoint:** `core/src/sandboxing/mod.rs::execute_env(ExecRequest, stdout_stream)`.
All four tool paths funnel through it:

| Caller | File:line | Clean command available as |
|---|---|---|
| shell tool | `core/src/tools/runtimes/shell.rs:260` | `req.command: Vec<String>` (argv) |
| apply_patch | `core/src/tools/runtimes/apply_patch.rs:225` | `req.changes: HashMap<PathBuf, FileChange>` |
| generic exec | `core/src/exec.rs:227` (`process_exec_tool_call`) | `params.command: Vec<String>` |
| command/exec | `app-server/src/command_exec.rs:205` | `CommandExecParams.command` |

**Critical:** by the time control reaches `execute_env`, the argv is already
**sandbox-wrapped** (e.g. `bwrap … <realcmd>`) by `SandboxManager::transform`
(`build_exec_request`, `exec.rs:232`). So we must intercept *higher*, at the
runtime layer, where the command is still the clean `SandboxCommand`
{program, args, cwd, env} / `FileChange` map.

**apply_patch detail:** `ApplyPatchRuntime::run` (`runtimes/apply_patch.rs:208`)
does NOT write files in-process — it builds a self-invocation
`codex --codex-run-as-apply-patch <patch>` (`CODEX_CORE_APPLY_PATCH_ARG1`) and
runs *that* through `execute_env`; the subprocess parses the patch and does the
`std::fs::write/remove_file/create_dir_all` in `apply-patch/src/lib.rs:293-327`.
We do NOT forward that self-invoke command (the executor has no `codex` binary).
Instead we translate the already-resolved `req.changes` map directly to executor
file ops.

## Design (Design B — runtime-layer hooks, clean commands)

### 1. `core/src/claw_executor/` — Rust client crate/module
- Reads `CLAW_EXECUTOR_URL` (+ session bind: workdir, env). Lazy-connects per
  session, caches the connection.
- Speaks claw Executor protocol (mirror `internal/executor` in claw-workspace):
  - first frame `BindRequest{workdir, env, …}`
  - per call `Request{id, tool, args}` → `Response{id, content, isError, exitCode}`
  - WS transport (gorilla-compatible) or newline-JSON; tools: `bash/read/write/
    edit/glob/grep` (+notebookedit/webfetch).
- `call(tool, args) -> Response`. Connection bound to the codex thread/session.

### 2. shell → executor `bash`
Hook the shell runtime (and `process_exec_tool_call`) before `env_for`/
`execute_env`: when `CLAW_EXECUTOR_URL` set, forward the clean argv to executor
`bash`, synthesize `ExecToolCallOutput{exit_code, stdout, aggregated_output,
duration, …}` from `Response{content, exitCode}`. Skip sandbox transform entirely.

### 3. apply_patch → executor `write`/`read`/`bash rm`
Hook `ApplyPatchRuntime::run` before `build_sandbox_command`. For each
`(path, FileChange)` in `req.changes`:
- `Add{content}` → executor `write{file_path=path, content}`
- `Delete` → executor `bash{command:"rm -f <path>"}` (no native delete tool)
- `Update{unified_diff, move_path}` → executor `read{path}` to get the original,
  apply `unified_diff` **in-brain** (reuse `codex_apply_patch` crate), executor
  `write` the result; if `move_path`, `write` new path + `rm` old.
Synthesize a success/fail `ExecToolCallOutput`.

### 4. unified_exec + command/exec
Same forwarding as shell (argv → executor `bash`). v1 may defer interactive
pty/streaming variants (note below).

## Impedances (must handle / accept)

- **argv ↔ shell-string.** Executor `bash` runs a *string* in a persistent bash;
  codex passes argv. Map: if argv == `[shell, -lc|-c, script]` → pass `script`;
  else shell-quote argv into one command. (Most codex shell calls are `bash -lc`.)
- **per-call cwd/env.** Executor `bash` has no per-call cwd/env args (session-level
  only). codex passes per-call `cwd`/`env`. Workaround v1: prefix
  `cd <cwd> && env K=V … <cmd>`; cleaner: extend executor `bash` args with
  `cwd`/`env` (claw-workspace side change). Decide in F2.
- **stdout/stderr split.** Executor `Response.content` is merged output; codex
  `ExecToolCallOutput` wants stdout/stderr/aggregated separate. Map content →
  aggregated_output (+ stdout), stderr empty. Acceptable.
- **streaming.** codex streams stdout deltas (`StdoutStream`) to the UI; executor
  returns full output at completion. v1: deliver full output at end, no live
  deltas. Acceptable.
- **pty/tty + interactive (command/exec tty, unified_exec sessions).** Executor
  `bash` is not a pty. Defer interactive cases in v1; note clearly.
- **exit code.** Executor `Response.exitCode` → `ExecToolCallOutput.exit_code`.
  bash gives real codes; file ops give 0/1.

## Build / integration (later phases, claw-workspace side)
- F5: build modded codex (musl), container-verify shell+apply_patch hit
  claw-executor (file lands on executor workdir, not the brain).
- F6: claw-workspace `Dockerfile.runtime` pulls our codex binary (not the
  official tarball); bump the codex adapter from 0.134 to fork version; sidecar
  injects `CLAW_EXECUTOR_URL` + spawns `claw-executor` (reuse `pattern2_spawn`);
  `usePattern2For` allows codex.
- F7: deploy-verify a real codex task is data-local.
