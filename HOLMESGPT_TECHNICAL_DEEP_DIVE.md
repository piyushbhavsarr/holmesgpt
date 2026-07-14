# HolmesGPT — Technical Deep-Dive (AI Agent Implementation)

> A senior-engineer's tour of the full HolmesGPT implementation: how the agentic
> orchestrator works, how queries are accepted, how responses are generated, and
> how the supporting machinery (DB/CRUD, auth, tenancy, DAO, service hops,
> background workers) fits together. Every claim is anchored to a `file:line`
> reference in this repository so you can jump straight to the source.

---

## 0. TL;DR — the mental model

HolmesGPT is an **AI SRE agent**. At its heart is a single **tool-calling agentic
loop** (`ToolCallingLLM`) that repeatedly asks an LLM "what should I do next",
executes the tools the LLM requests (kubectl, Prometheus, Loki, Datadog, bash,
MCP servers, …), feeds the results back, and loops until the LLM produces a final
answer. Everything else in the codebase is scaffolding around that loop:

- **Two front doors** feed the same loop: a **CLI** (`holmes ask/investigate`) and
  an **HTTP server** (`POST /api/chat`).
- **Three background subsystems** drive the loop without a human: a **conversation
  worker** (a Postgres-backed job queue with Supabase Realtime pub/sub), a
  **scheduled-prompts executor** (cron-style health checks), and a **remote
  tool-call worker** (cross-cluster tool execution).
- **Persistence** is not owned by Holmes. Holmes is a per-customer worker that
  authenticates as a **service account** against the shared multi-tenant
  **Robusta Supabase** (Postgres + PostgREST + GoTrue). A single DAO
  (`SupabaseDal`) is the choke-point; everything is scoped by one `account_id`
  (the tenant).
- **LLM access** goes through a provider-agnostic abstraction (`DefaultLLM`) built
  on **LiteLLM**, which normalizes OpenAI / Anthropic / Azure / Bedrock / Gemini /
  Robusta-AI and patches LiteLLM's gaps (token counting, pricing, truncation).

```
                         ┌──────────────────────────────────────────────┐
   CLI  ── holmes ask ──►│                                              │
                         │            ToolCallingLLM                    │
  HTTP  ─ POST /api/chat►│  (the agentic loop — call_stream / call)     │──► LLM (LiteLLM)
                         │                                              │◄── tool schema
  Worker ─ Supabase job►│   ┌─ build prompts                           │
  Sched  ─ cron run ────►│   ├─ LLM completion (1 iteration)           │──► Tools (parallel, 16-way)
  Remote ─ tool row ────►│   ├─ execute tool_calls (ThreadPool)        │      kubectl / prom / loki /
                         │   ├─ compaction / spill-to-disk             │      datadog / bash / MCP ...
                         │   └─ repeat until ANSWER_END                │
                         └──────────────────────────────────────────────┘
                                        │
                                        ▼
                         SupabaseDal (DAO) ── Robusta Supabase (multi-tenant Postgres)
                         robusta_client ──── Robusta backend (models, platform-mcp relay)
```

---

## 1. Repository topology

| Area | Location | Role |
|---|---|---|
| CLI entry | `holmes/main.py`, `holmes_cli.py` | Typer app: `ask`, `investigate`, `toolset`, `generate`, `checks`, `version` |
| Interactive REPL | `holmes/interactive.py` | Slash commands + streaming Rich renderer |
| HTTP server | `server.py` | FastAPI app: `/api/chat`, `/api/model`, `/api/info`, `/api/oauth/callback`, health |
| Admin sub-app | `holmes/admin/admin_api.py` | Hot-reload endpoints (`/api/admin/reload/*`) |
| Checks sub-app | `holmes/checks/checks_api.py` | `POST /api/checks/execute` (operator health checks) |
| **Orchestrator** | `holmes/core/tool_calling_llm.py` | The agentic loop (`ToolCallingLLM`) |
| Prompt assembly | `holmes/core/prompt.py`, `holmes/plugins/prompts/*.jinja2` | System + user prompt construction |
| Message building | `holmes/core/conversations.py` | Follow-up message assembly |
| LLM abstraction | `holmes/core/llm.py` | `LLM` ABC, `DefaultLLM`, `LLMModelRegistry` |
| Config | `holmes/config.py`, `holmes/core/config.py` | `Config` god-object + factories |
| Tools / toolsets | `holmes/core/tools.py`, `holmes/core/toolset_manager.py` | Tool/Toolset object model, loading, prereqs |
| Tool registry | `holmes/core/tools_utils/tool_executor.py` | Runtime tool name resolution |
| Toolset plugins | `holmes/plugins/toolsets/` | 46 toolsets (YAML + Python) |
| Issue sources | `holmes/plugins/sources/` | AlertManager, Jira, GitHub, PagerDuty, OpsGenie |
| Destinations | `holmes/plugins/destinations/` | Slack, PagerDuty |
| **DAO / DAL** | `holmes/core/supabase_dal.py` | All tenant-scoped persistence |
| Robusta client | `holmes/clients/robusta_client.py` | Hops to the Robusta backend |
| **Workers** | `holmes/core/conversations_worker/`, `holmes/core/scheduled_prompts/` | Background processing |
| Context mgmt | `holmes/core/truncation/`, `holmes/core/tools_utils/tool_context_window_limiter.py` | Compaction + spill-to-disk |
| Usage / tracing | `holmes/core/usage_recorder.py`, `holmes/core/otel_tracing.py`, `holmes/core/tracing.py` | Telemetry |

---

## 2. Query acceptance — the two front doors

Both front doors converge on the *same* orchestrator (`ToolCallingLLM`) and the
*same* prompt builders. What differs is how the request is received and how the
stream is rendered back.

### 2.1 HTTP: `POST /api/chat` (`server.py:499-753`)

This is the primary production entry. Request model: `ChatRequest`
(`holmes/core/models.py:319-339`), extending `ChatRequestBaseModel`
(`models.py:195-316`). Salient request fields:

- `ask` — the user question; `conversation_history` — prior turns in OpenAI
  format (**first message must be `role:system`**, enforced by the
  `check_first_item_role` validator at `models.py:284-316`, which also JSON-parses
  a raw body when the client omits `Content-Type`).
- `stream` — SSE vs synchronous; `model` — per-request model override.
- `enable_tool_approval` + `tool_decisions` — the human-in-the-loop approval flow.
- `frontend_tools` + `frontend_tool_results` — tools the browser executes (pause/resume).
- `images`, `response_format` (structured output), `behavior_controls` (prompt-component toggles).
- Usage-analytics fields: `user_id`, `user_email`, `request_type`, `request_source`,
  `source_ref`, `conversation_id`, `conversation_source`, `meta`, `is_internal`.

**Request pipeline** (`server.py:499-753`):

1. `open_experiment_from_request()` — optional Braintrust experiment routing from the `X-Braintrust-Experiment` header (opt-in, `server.py:147-177`).
2. Translate `behavior_controls` → `prompt_component_overrides` keyed by `PromptComponent` (`server.py:517-526`).
3. Build default `follow_up_actions` (Logs/Graphs/Articles) unless `already_answered()` (`server.py:528-549`).
4. Assemble `request_context` from **pass-through headers** (`extract_passthrough_headers`, `server.py:447-472`, forwards all headers except an auth blocklist) plus `user_id`, `conversation_id`, `cluster_name` (`server.py:551-562`). This dict is what reaches toolsets and the per-user OAuth resolver.
5. Open **tool-result storage** — a filesystem context manager for spilling oversized tool outputs (`server.py:564-565`).
6. **Build the agent**: `config.create_toolcalling_llm(dal, [CORE, CLUSTER], enable_all_toolsets_possible=False, PrerequisiteCacheMode.DISABLED, reuse_executor=True, model, tracer, tool_results_dir)` (`server.py:567-576`).
7. Fetch `global_instructions` from the DAL (`server.py:578`).
8. **Build messages** via `build_chat_messages(...)` (`server.py:593-603`) — or, for a "resume-only" turn carrying only `tool_decisions`/`frontend_tool_results` and no new `ask`, reuse the existing history verbatim (`server.py:585-591`).
9. `inject_frontend_tools(ai, frontend_tools)` clones the executor with the browser-defined tools (`server.py:606-608`); a collision → 400; pause-mode tools without streaming → 400.
10. Dispatch to the **streaming** (`server.py:622-659`) or **synchronous** (`server.py:660-743`) branch.

**Streaming branch** wraps `request_ai.call_stream(...)` in `stream_with_usage_recording(...)`, then in `stream_chat_formatter(...)` (SSE), and returns a `StreamingResponse(media_type="text/event-stream")`. **Synchronous branch** calls `request_ai.call(...)` (which internally drains `call_stream`) and returns a `ChatResponse` (`models.py:349-356`).

**Error mapping** (`server.py:744-753`): `HTTPException` re-raised first; `AuthenticationError`→401; `litellm.RateLimitError`→429; everything else→500.

### 2.2 CLI: `holmes ask` (`holmes/main.py:193-442`)

Entry is `run()` (`main.py:1084-1088`) which injects `ask` when invoked bare, then Typer routes to the `ask` command. The console-script binding is `holmes = "holmes.main:run"` (`pyproject.toml:9-10`); `holmes_cli.py` is a dev shim.

Flow: `Config.load_from_file(...)` (CLI options win over file, `config.py:215-256`) → `create_toolcalling_llm(toolset_tag_filter=[CORE, CLI], enable_all_toolsets_possible=True, ...)` (`main.py:361-369`). Then:

- **Interactive** (default): `run_interactive_loop(ai, console, prompt, ...)` (`interactive.py:2275`).
- **Non-interactive** (piped stdin or `--no-interactive`): `build_initial_ask_messages(...)` → `ai.call(messages, request_context=_CLI_REQUEST_CONTEXT)` → `handle_result(...)` (`main.py:399-439`).

Every CLI LLM call passes `_CLI_REQUEST_CONTEXT = {"user_id": DEFAULT_CLI_USER}` (`main.py:44-47`) so the OAuth token manager stays mode-agnostic.

`investigate <source>` subcommands (`alertmanager`, `jira`, `github`, `pagerduty`, `opsgenie`, `ticket`) all follow: create source via a `Config.create_*_source` factory → `source.fetch_issues()` → per-issue `_investigate_issue(ai, issue, config)` (`main.py:163-189`, builds a terse-analysis system prompt with `ask_user_enabled=False`) → `handle_result`, optionally `source.write_back_result(...)` with `--update`.

### 2.3 Interactive REPL (`holmes/interactive.py`)

`run_interactive_loop` (`interactive.py:2275-2850`) is a threaded streaming architecture:

- A **background thread** runs `ai.call_stream(...)` and pushes each `StreamMessage` onto a `queue.Queue` (`interactive.py:2620-2681`); `contextvars` are copied so trace spans nest.
- A **second thread** watches stdin in cbreak mode for an Escape keypress to set `cancel_event` and interrupt the LLM (`interactive.py:2225-2273`).
- The **main thread** drains the queue and feeds events to `AgenticProgressRenderer` (`interactive.py:441-1143`), a Rich `Live` two-pane display (Tasks/Tools panel + scrolling tool-output pane). On `APPROVAL_REQUIRED` it pauses Live, prompts via `ai._prompt_for_approval_decisions(...)`, resumes.
- Slash commands (`interactive.py:1145-1168`): `/config /exit /help /clear /tools /auto /last /run /shell /context /show /feedback`.

The `--bash-always-allow` / `--bash-always-deny` flags select the approval callback (`interactive.py:2315-2328`).

---

## 3. The orchestrator — `ToolCallingLLM` (the agentic loop)

**File:** `holmes/core/tool_calling_llm.py`. This is the single most important
module: everything that "acts like an agent" lives here.

### 3.1 Object shape

`ToolCallingLLM.__init__(tool_executor, max_steps, llm, tool_results_dir, tracer)`
(`tool_calling_llm.py:199-211`). `max_steps` defaults to 100 (`Config.max_steps`).
`with_executor(...)` returns a shallow clone with a different `ToolExecutor` — this
is how per-request frontend tools are injected without mutating the shared instance
(`tool_calling_llm.py:213-226`).

### 3.2 `call_stream` — the real engine (`tool_calling_llm.py:1031-1462`)

Crucial design note (`tool_calling_llm.py:1044-1046`): **this does NOT call
`llm.completion(stream=True)`**. Instead it streams **one agent *iteration* at a
time** — each yielded event corresponds to a step in the investigation, not a token.
It emits `StreamMessage`s of type `START_TOOL`, `TOOL_RESULT`, `AI_MESSAGE`,
`TOKEN_COUNT`, `APPROVAL_REQUIRED`, `ANSWER_END`, and compaction start/done
(`holmes/utils/stream.py`).

**Preamble — resume handling** (before the loop):

1. `_execute_tool_decisions(...)` — if `tool_decisions` are present, execute the approved tools / inject denials for rejected ones (`tool_calling_llm.py:1061-1067`, impl `252-411`). Approvals are validated against a **signed HS256 token** minted per pending tool call (see §12).
2. `_process_frontend_tool_results(...)` — inject results for tools the browser executed (`tool_calling_llm.py:1073-1079`, impl `479-561`).
3. `_resolve_orphaned_tool_calls(...)` — deny any `tool_use` the user abandoned (closed the modal / asked a new question). Without this the next LLM call fails because providers require every `tool_use` block to be followed by a `tool_result` block (`tool_calling_llm.py:1084-1089`, impl `413-477`).

**Main loop** `while i < max_steps` (`tool_calling_llm.py:1101-1462`):

```
i += 1
if last step: drop tools (force a final textual answer)          # 1108
check_compaction_needed → maybe yield COMPACTION_START           # 1111-1113
compact_if_necessary(...) → may raise CompactionInsufficientError# 1116-1147
with trace_span "gen_ai.chat":
    full_response = llm.completion(messages, tools, tool_choice="auto",
                                   response_format, temperature, stream=False,
                                   drop_params=True)               # 1163-1171
    accumulate RequestStats (tokens, cost) + OTel metrics
messages.append(response_message)                                 # 1238
yield TOKEN_COUNT                                                 # 1244
if no tool_calls:
    capture finish_reason; yield ANSWER_END; return               # 1249-1274
# else fan out the requested tool calls in parallel:
with ThreadPoolExecutor(max_workers=16):                          # 1295
    for each tool call: submit _invoke_llm_tool_call; yield START_TOOL
    as each completes:
        if APPROVAL_REQUIRED → collect pending approval / mint token
        elif FRONTEND_PAUSE  → collect pending frontend call
        else → append tool result to messages; yield TOOL_RESULT
if pending approvals or frontend calls:
    yield APPROVAL_REQUIRED; return                               # 1428-1444
# re-fetch tools if the tool list changed (skill/OAuth discovery) # 1449-1458
```

If the loop hits `max_steps` it raises `Too many LLM calls` (`tool_calling_llm.py:1460-1462`).

**Parallel tool execution** is the key throughput lever: each batch of tool calls
the LLM requests is fanned out across a throwaway 16-way `ThreadPoolExecutor`
(`tool_calling_llm.py:1295-1322`), with cooperative cancellation via `cancel_event`.
Note the two-level concurrency: the outer worker/request pool, and this inner
per-batch tool pool.

### 3.3 `call` — synchronous wrapper (`tool_calling_llm.py:575-694`)

`call` simply **drains `call_stream`** in a `while True` loop, reconstructing an
`LLMResult`. On `APPROVAL_REQUIRED` it prompts through the `approval_callback`
(CLI) and re-enters the stream with `tool_decisions`; frontend-pause tools can't
run in sync mode and produce an "Investigation paused" result
(`tool_calling_llm.py:656-680`). On `ANSWER_END` it dedupes tool calls and returns
`LLMResult(result, tool_calls, num_llm_calls, messages, metadata, finish_reason, **stats)`.

### 3.4 A single tool invocation (`_invoke_llm_tool_call`, `tool_calling_llm.py:866-984`)

Per tool call, inside a `holmesgpt.tool.<name>` span:

1. Parse JSON arguments; if not user-approved, run `prevent_overly_repeated_tool_call` (refuses an identical prior call this session — safe because tools are read-only, `holmes/core/safeguards.py:24-50`).
2. `_directly_invoke_tool_call(...)` (`743-803`): lazily initialize the toolset (`ensure_toolset_initialized`), resolve the `Tool` (incl. per-user OAuth tools), build a `ToolInvokeContext`, call `tool.invoke(params, context)`. OAuth tools discovered by a `_connect` placeholder are stored for the user.
3. Build a `ToolCallResult` (`holmes/core/models.py:11-62`), then `spill_oversized_tool_result(...)` (§9) to keep a huge result out of the context window.
4. Record OTel tool metrics + span log.

The result carries a `StructuredToolResult` (`tools.py:96-140`) with `status` ∈
{SUCCESS, ERROR, NO_DATA, APPROVAL_REQUIRED, FRONTEND_PAUSE}. `to_llm_message()`
formats it back into an OpenAI `role:tool` message (with vision content when the
tool returned images, `models.py:19-46`).

---

## 4. Response generation & prompt engineering

### 4.1 Prompt assembly (`holmes/core/prompt.py`)

Prompts are decomposed into togglable **`PromptComponent`s** (`prompt.py:12-26`):
`INTRO`, `ASK_USER`, `TODOWRITE_INSTRUCTIONS`, `TOOLSET_INSTRUCTIONS`,
`GENERAL_INSTRUCTIONS`, `STYLE_GUIDE`, `CLUSTER_NAME`, `SYSTEM_PROMPT_ADDITIONS`,
plus user-side `FILES`, `TODOWRITE_REMINDER`, `TIME_SKILLS`. Each component's
enablement is resolved with precedence **env var (`ENABLED_PROMPTS`) > API/CLI
override > default** (`is_component_enabled`, `prompt.py:97-114`). This is how
`--fast-mode` (disable TodoWrite) and `behavior_controls` surgically strip sections.

- `build_system_prompt(...)` (`prompt.py:177-218`) renders `builtin://generic_ask.jinja2`.
- `build_user_prompt(...)` (`prompt.py:224-257`) appends attached files, the TodoWrite reminder, and skills/global-instructions; returns a vision content array when images are present.
- `build_initial_ask_messages(...)` (`prompt.py:297-326`) assembles `[{system}, {user}]`.
- For follow-ups, `build_chat_messages(...)` (`conversations.py:46-92`) reuses history and calls `add_or_update_system_prompt(...)` (`conversations.py:15-43`) to refresh the system prompt in place while preserving prior turns.

### 4.2 The master system prompt (`holmes/plugins/prompts/generic_ask.jinja2`)

This 364-line template *is* the agent's behavior spec. Highlights:

- **Identity & tool etiquette** (`:1-6`): "tool-calling AI assistant… ask for multiple tool calls at the same time… don't say 'based on the tool output'."
- **Multi-cluster awareness** (`:7-18`): a strict procedure for verifying that data actually belongs to the cluster the user named, and never silently relabeling data from one cluster as another.
- **TodoWrite planning** (`:36-262`): mandates the LLM start multi-step investigations by calling the `TodoWrite` tool to build a task list, with explicit parallel-execution rules and a "five whys" methodology, phase-based continuation, and a mandatory final-review self-critique phase.
- **General instructions** (`:264-303`): root-cause discipline, hedging language for unconfirmed causes, treating error messages as exact evidence, Kubernetes-specific investigation heuristics.
- **Toolset instructions** (`:305-307`) `{% include %}` `_toolsets_instructions.jinja2`, which stitches each enabled toolset's own `llm_instructions` into the prompt and lists disabled/failed toolsets with setup URLs (`_toolsets_instructions.jinja2:1-71`).
- **Style guide** (`:337-360`): "be painfully concise", distinguish confirmed facts from hypotheses.

The layering principle: **each toolset renders its own `llm_instructions`** (at
prerequisite time, e.g. Prometheus `_reload_llm_instructions`), and the master
template stitches them together — so toolset authors contribute prompt content
without editing the core prompt.

### 4.3 Structured multi-step planning — `TodoWrite`

The `investigator` toolset (`holmes/plugins/toolsets/investigator/core_investigation.py`)
exposes the `TodoWrite` tool. It's a `ToolsetTag.CORE`, always-enabled, `_is_core`
toolset that lets the LLM persist a task list which is re-surfaced in later prompts.
This is HolmesGPT's structured investigation planner — the prompt forces the first
tool call to be `TodoWrite`.

---

## 5. LLM abstraction — `holmes/core/llm.py`

### 5.1 `LLM` ABC and `DefaultLLM`

`LLM` (`llm.py:308-351`) declares `get_context_window_size`,
`get_maximum_output_token`, `count_tokens`, `completion`. `DefaultLLM`
(`llm.py:354-815`) is the LiteLLM-backed implementation.

- **`check_llm`** (`llm.py:390-494`) — per-provider credential validation: Robusta models short-circuit (Holmes holds no upstream keys); watsonx / bedrock (incl. boto3 default chain + web-identity) / github_copilot / azure (incl. Entra AD token) each get bespoke handling; else `litellm.validate_environment`.
- **`completion`** (`llm.py:648-777`) — the central call. Notable gap-patching over LiteLLM:
  - Only sends `tools`/`tool_choice` when `tool_choice=="auto"` (`:661-663`).
  - Injects `THINKING` / `EXTRA_HEADERS` / `REASONING_EFFORT` from env.
  - Strips `temperature: null` sentinels so `None` never leaks to providers that reject it (`:685-693`).
  - **Always sends an explicit `max_tokens`** (`:704-709`) to avoid LiteLLM's silent 4096 default truncation (`finish_reason="length"`).
  - Prompt-caching hint via `cache_control_injection_points` at message −1, except Gemini routes which reject it (`:746-753`).
  - Robusta name correction `provider/model` → `openai/model` so LiteLLM treats the Robusta proxy as OpenAI-compatible (`:633-646`).
- **`count_tokens`** (`llm.py:542-631`) — returns a `ContextWindowUsage` broken down by role, with **per-message caching** (invalidated on mutation) and an **Anthropic image-token correction** (LiteLLM undercounts Claude images; Holmes applies `(w*h)/750` with a 1568px bounding box).
- **Sizing**: `get_context_window_size` (`llm.py:511-537`) and `get_maximum_output_token` (`llm.py:779-815`, reserves `max(64000, ctx*12%)` then caps to the model's real output limit). Both overridable via env.

### 5.2 `LLMModelRegistry` (`llm.py:818-1093`)

Loads models from `MODEL_LIST_FILE_LOCATION` (default `/etc/holmes/config/model_list.yaml`
for Helm) → `~/.holmes/model_list.yaml` (`llm.py:832-843`). A `ModelEntry`
(`llm.py:190-211`) uses `extra="allow"` so pricing/provider args survive.
`configure_robusta_ai_model` (`llm.py:932-978`) dynamically registers per-account
models fetched via the DAL session token. `_register_pricing_for_loaded_models`
(`llm.py:860-913`) teaches LiteLLM per-token prices for models absent from its
bundled cost map (otherwise usage events report `$0`). `get_model_params`
(`llm.py:999-1045`) resolves the model key (explicit → Robusta default → config → first entry).

---

## 6. Configuration system

### 6.1 `holmes/core/config.py`
A 5-line module defining the single path constant
`config_path_dir = $HOLMES_CONFIGPATH_DIR or ~/.holmes` — isolated here to break a
circular import between `holmes/config.py` and `holmes/core/llm.py`.

### 6.2 `holmes/config.py` — the `Config` god-object

A Pydantic model holding **all** runtime config (`config.py:94-152`): model
selection, API keys (`SecretStr`), per-source credential blocks
(`alertmanager_*`, `jira_*`, `github_*`, `slack_*`, `pagerduty_*`, `opsgenie_*`),
toolset config, and `mcp_servers`. Lazy singletons guarded by a lock
(`config.py:157-165`): `toolset_manager`, `dal`, `llm_model_registry`, cached tool executor.

**Loading**: `load_from_file` (`config.py:215-256`) merges file YAML with CLI kwargs
(**CLI wins**, non-`None` only); `load_from_env` (`config.py:271-310`) is the
server path (sets `should_try_robusta_ai=True`, derives cluster name).

**Factory methods** — the extension surface:
- `create_tool_executor` (`config.py:348-450`) — unified executor factory keyed on `(sorted tags, enable_all)`, with a `reuse_executor` cache built under lock; delegates toolset loading to `toolset_manager.prepare_toolsets(...)` and wires OAuth.
- `refresh_tool_executor` (`config.py:452-510`) — re-checks prereqs live (for MCP toolsets that re-fetch tool lists), swaps the cache only when status/tool-list changed.
- `reload_toolsets` / `reload_models` (`config.py:512-573`) — hot-reload by resetting lazy singletons.
- `create_toolcalling_llm` (`config.py:575-639`) — `_get_llm` + `create_tool_executor` → `ToolCallingLLM`. LLM built first so model info logs during toolset loading.
- `create_*_source` / `create_slack_destination` (`config.py:653-747`) — issue-source and destination factories, validating and unwrapping secrets.

`_get_llm` (`config.py:761-812`) resolves a `ModelEntry` into a concrete
`DefaultLLM`; for Robusta models it fetches fresh `(account_id, token)` from the
DAL and forms `api_key = f"{account_id} {token}"` per call (the token expires).

---

## 7. Tools & toolsets

### 7.1 Object model (`holmes/core/tools.py`)

- **`StructuredToolResult`** (`tools.py:96-140`) — canonical tool output (status/error/data/images/params/elapsed).
- **`Tool` ABC** (`tools.py:284-531`) — `invoke()` (`:353-398`) is a template method: log → **approval gate** (unless `user_approved`) → coerce params to JSON-Schema types → `_invoke()` → apply transformers → log size. Approval is decided by toolset-level `approval_required_tools` fnmatch patterns *then* the tool's `requires_approval` override (`:400-427`).
- **`YAMLTool`** (`tools.py:533-681`) — declarative bash/script tools. Auto-infers `{{ var }}` params, renders Jinja with **`shlex.quote`-sanitized** params (`sanitize_params`, `:150-161`), runs under `/bin/bash` with a ulimit memory guard and OOM-hint detection.
- **Prerequisites** (`tools.py:684-716`): Static / Command / Environment / Callable, checked fast→slow so cheap config checks fail before slow network commands (`_prereq_priority`).
- **`Toolset`** (`tools.py:719-1146`) — the plugin unit (`extra="forbid"`). Key fields: `enabled`, `tools`, `tags` (default `[CORE]`), `config`/`config_classes`, `llm_instructions`, `approval_required_tools`, `expose_remotely` (cross-cluster), `_is_core` (never remotely exposable). `check_prerequisites` (`:954-1041`) commits status atomically to survive a concurrent timeout handler; `lazy_initialize` (`:1089-1109`) defers expensive checks to first tool use with double-checked locking.

### 7.2 Loading & lifecycle (`holmes/core/toolset_manager.py`)

`ToolsetManager` discovers built-ins + config + CLI + programmatic toolsets, merges
overrides (`override_with`), tag-filters (CLI: `[CORE, CLI]`; server: `[CORE, CLUSTER]`),
and runs prerequisite checks **in parallel with a shared monotonic deadline**
(`check_toolset_prerequisites`, default 20s). It honestly documents that Python
can't interrupt a thread stuck in C code, so toolset authors must set explicit I/O
timeouts. `prepare_toolsets` maps `PrerequisiteCacheMode` (DISABLED/ENABLED/FORCE_REFRESH)
to a load strategy; status is cached to `~/.holmes/toolsets_status.json`.

### 7.3 Runtime registry (`holmes/core/tools_utils/tool_executor.py`)

`ToolExecutor` (`tool_executor.py:60-193`) is a **registry/resolver, not a parallel
engine** (the parallelism lives in `ToolCallingLLM`). It filters ENABLED toolsets,
builds `tools_by_name` + `_tool_to_toolset`, and resolves **MCP tool-name
collisions** by namespacing colliding MCP tools as `{toolset}__{tool}`
(`resolve_tool_name_collisions`, `:23-57`). `clone_with_extra_tools` (`:153-173`)
injects per-request frontend tools without mutating the shared instance;
`get_all_tools_openai_format` (`:177-193`) applies per-user OAuth substitution.

### 7.4 Plugin architecture (`holmes/plugins/toolsets/`)

46 toolsets, a mix of **declarative `.yaml`** (kubernetes, helm, argocd, docker, aks…)
and **Python packages** (prometheus, bash, datadog, grafana, elasticsearch, kafka,
mongodb…). The loader (`holmes/plugins/toolsets/__init__.py`) registers built-ins,
and `load_python_toolsets` (`:100-148`) is the hard-coded registry that is the
primary extension point for Python toolsets. `multi_instance.py` wraps a
single-endpoint toolset to support multiple configured instances, exposing children
tools via `_RoutingTool` proxies and adding a `<name>_list_instances` discovery tool.

**Bash safety** (`bash/validation.py`): commands are AST-parsed with `bashlex`, each
segment prefix-matched against allow/deny lists, with a `PREFIX_NOT_IN_COMMAND`
check that catches the LLM fabricating a benign prefix for a dangerous command;
approval-required prefixes flow back through the `Tool.invoke` approval gate.

### 7.5 Output transformers (`holmes/core/transformers/`)

Tools can declare `transformers` (e.g. `llm_summarize`) applied in `_apply_transformers`
(`tools.py:429-514`) only on SUCCESS. `llm_summarize` is reverted if its output
isn't actually smaller than the input — a guard against wasted tokens. This is part
of the "keep petabyte-scale data out of the context window" story.

---

## 8. Issue sources & destinations (`holmes/plugins/`)

`SourcePlugin` (`interfaces.py:8-21`): `fetch_issues()` (required),
`fetch_issue(id)`, `stream_issues()`, `write_back_result(issue_id, LLMResult)`.
`DestinationPlugin` (`interfaces.py:25-33`): `send_issue(issue, result)`.

- **AlertManager** (`sources/prometheus/plugin.py:22-155`) — fetches `/api/v2/alerts` (active, non-silenced, non-inhibited) or a local file; issue id = `{alertname}-{fingerprint}-{startsAt}`.
- **Jira / JiraServiceManagement** (`sources/jira/__init__.py`) — JQL query + write-back to the ticket.
- **PagerDuty / GitHub / OpsGenie** — analogous fetch + write-back.

All constructed via `Config.create_*_source` factories that validate creds and
unwrap `SecretStr`. Slack destination (`destinations/slack/`) sends findings back.

---

## 9. Context-window management (three mechanisms)

All three cross-reference `docs/reference/context-management.md`.

1. **Conversation-history compaction** (`truncation/input_context_window_limiter.py` + `truncation/compaction.py`). Before each LLM iteration, `check_compaction_needed` fires a `COMPACTION_START` event when `(tokens + max_output) > ctx * 95%`; `compact_if_necessary` LLM-summarizes the middle of the conversation while preserving the system prompt and last user message verbatim, accepting the result only if it's actually smaller. If compaction still can't fit, it raises `CompactionInsufficientError` telling the user to start a new conversation.
2. **Single-tool-result spill-to-disk** (`tools_utils/tool_context_window_limiter.py`). `spill_oversized_tool_result` (`:30+`) writes a tool result that exceeds `get_max_token_count_for_single_tool()` to the filesystem and hands the LLM a pointer it can `read` via bash — with a guard against re-reading an oversized image forever.
3. **Evidence truncation** (`truncation/dal_truncation_utils.py`) — hard char-count truncation of investigation evidence before it enters context.

These are invoked from the orchestrator (`tool_calling_llm.py:1111-1147` for
compaction; `:954-960` for spill).

---

## 10. Persistence — DAO / DAL / auth / tenancy (`holmes/core/supabase_dal.py`)

### 10.1 The model

Holmes is **not** the system-of-record. It is one worker per customer that
authenticates as a **service account** against the shared multi-tenant **Robusta
Supabase** (Postgres + PostgREST + GoTrue). `SupabaseDal` is the single DAO
choke-point; every operation is scoped by one `account_id` (the tenant) and usually
`cluster`. Row-Level Security (RLS) on the DB enforces isolation; sensitive
multi-row / atomic operations go through **SECURITY DEFINER Postgres RPCs** rather
than direct table access. There is no cross-tenant query path — a pod only ever
holds one account's token.

### 10.2 Connection & auth

- **Connection** (`supabase_dal.py:217-266`): a hardened `httpx.Client` on a custom `SupabaseRetryTransport` — **HTTP/1.1 only** (httpcore's sync HTTP/2 isn't thread-safe and the client is shared across threads), retries `RemoteProtocolError` (Supabase edge reaps idle sockets), honors corporate CA bundles. Token cache is a `TTLCache` (~23h) under a lock.
- **Service-account sign-in** (`sign_in`, `supabase_dal.py:372-427`): GoTrue email/password → JWT propagated to PostgREST; the returned `user.id` becomes `self.user_id`. Rich diagnostics distinguish DNS vs firewall vs TLS failures.
- **JWT-expiry auto-retry** (`patch_postgrest_execute`, `supabase_dal.py:268-290`): monkeypatches `execute` to re-sign-in and replay once on `PGRST301`/expired — how a long-lived pod survives JWT rotation.
- **Config source of truth** (`supabase_dal.py:292-370`): the Robusta UI token (base64 JSON from `ROBUSTA_UI_TOKEN` or the sink token file) yields `account_id/url/api_key/email/password`; `self.enabled = all(...)` short-circuits every method if the store isn't configured.

### 10.3 Request-level auth (`server.py` + `holmes/utils/auth.py`)

- **API-key middleware** (`server.py:369-387`, active when `HOLMES_API_KEY` set): validates `X-API-Key` or `Authorization: Bearer` against the configured key; exempts `/healthz`,`/readyz`. It reads the **raw ASGI `scope["path"]`**, not `request.url.path`, to defeat Host-header path spoofing (CVE-2026-48710 / GHSA-86qp-5c8j-p5mr).
- **User identity**: `ChatRequest.user_id` (from relay session-token validation upstream) and `user_email` flow into `request_context` and usage rows.

### 10.4 CRUD / RPC inventory (selected)

| Method | Table / RPC | Op | Scoping | Line |
|---|---|---|---|---|
| `get_issue_data` | `Issues`/`GroupedIssues`+`Evidence` | SELECT + evidence blacklist filter | `issue_id` | `supabase_dal.py:483-545` |
| `get_global_instructions_for_account` | `HolmesRunbooks` | SELECT | `account_id` | `:656-675` |
| `get_skill_catalog` / `get_skill_content` | `HolmesRunbooks` | SELECT | `account_id` (+cluster) | `:547-621` |
| `create_session_token` | `AuthTokens` | INSERT (write-only under RLS) | `account_id`,`user_id` | `:677-688` |
| `get_ai_credentials` | (cache) | returns `(account_id, token)` | tenant | `:690-702` |
| `upsert_holmes_status` | `HolmesStatus` | UPSERT | `account_id,cluster_id` | `:704-730` |
| `sync_toolsets` | `HolmesToolsStatus` | UPSERT + delete-stale | `account_id,cluster_id` | `:732-763` |
| `record_usage_event` | `HolmesUsageEvents` | INSERT (best-effort) | `account_id,cluster_id,user_id` | `:765-821` |
| `claim_scheduled_prompt_run` | RPC | atomic claim | `account_id,cluster,holmes_id` | `:856-884` |
| `is_realtime_enabled` | RPC | capability check (tri-state) | — | `:923-997` |
| `claim_n_pending_conversations` | RPC | claim ≤ N pending → running | `account_id,cluster_id,assignee` | `:999-1042` |
| `claim_n_pending_tool_calls` | RPC | claim remote tool calls | `account_id,cluster_id,assignee` | `:1044-1085` |
| `post_remote_tool_call_result` | RPC | atomic first-result-wins | `account_id,assignee` | `:1087-1144` |
| `post_conversation_events` | RPC | batch append + compaction | `account_id,conversation_id,assignee` | `:1146-1220` |
| `update_conversation_status` | RPC | status transitions | `account_id,conversation_id,assignee` | `:1222-1289` |
| `get_conversation_events` | RPC | flattened chronological read | `account_id,conversation_id` | `:1291-1343` |
| `get_oauth_token` / `upsert_oauth_token` / `delete_oauth_token` | `OAuthTokens` | encrypted, key-hash bound | `account_id,user_id,provider` | `:1394-1507` |

**Optimistic locking**: conversation/tool-call RPCs are guarded by
`assignee + request_sequence`. A "mismatch" surfaces as a terminal
`ConversationReassignedError` (or `_RemoteToolResultRejected`), deliberately
**excluded from tenacity retry** — this is the concurrency-safety primitive that
lets a worker bail cleanly when another replica or the user takes over the row,
with no distributed locks.

**Feedback is NOT persisted by Holmes** (`supabase_dal.py:823-828`): the frontend
calls the `public.record_feedback()` Postgres function directly under `auth.uid()`.
`holmes/core/feedback.py` holds only in-memory value objects; the link back is the
`request_id` injected into the usage event / response metadata.

### 10.5 Hops to other services

- **`robusta_client.py`** — `fetch_robusta_models(account_id, token)` POSTs to `{ROBUSTA_API_ENDPOINT}/api/llm/models/v2` (account-scoped model catalog); `fetch_holmes_info()` GETs the latest-version nag.
- **platform-mcp relay** (`robusta_platform_mcp` toolset) — outbound tool calls carry `X-Robusta-*` transport headers (cluster, conversation-id, tool-call-id, user-id) hardwired so the LLM can't forge them, and `Authorization: Bearer {account_id} {token}` from `get_ai_credentials()`.
- **ROBUSTA_AI LLM proxy** — the same session token is the bearer credential for the LLM proxy (`configure_robusta_ai_model`, `llm.py:932-978`).

### 10.6 Admin API (`holmes/admin/admin_api.py`)

A sub-app mounted at `/api/admin` **only if `ENABLE_ADMIN_API=true`** (`server.py:410-413`).
`POST /reload/toolsets|models|` hot-reload config from disk (`admin_api.py:62-119`).
No auth of its own — inherits the main app's API-key middleware. Does not touch the DB.

---

## 11. Workers & async subsystems

There is **no Celery / broker / Redis**. The "queue" is a Supabase Postgres table
plus Supabase **Realtime** (WebSocket pub/sub) used purely as a *trigger*.
Concurrency is stdlib **threading + ThreadPoolExecutor**, with a single asyncio
event loop confined to one daemon thread for the WebSocket. FastAPI endpoints are
sync functions. All three subsystems are started from `sync_before_server_start()`
(`server.py:206-231`) just before `uvicorn.run`, gated on `dal.enabled` and env
flags; all threads are `daemon=True` (no shutdown hook — they die with the process).

The `chat` route function is passed *as a callable* into both worker subsystems
(`server.py:756-766`) so they reuse the exact investigation entry point.

### 11.1 ConversationWorker (`conversations_worker/worker.py`)

A pull-based worker pool that claims "pending" conversation turns written to
Supabase by the frontend/relay, runs them through the streaming pipeline, and
writes streamed results back as `ConversationEvents`. Lifecycle:
`pending → running (claimed) → completed/failed`.

- **Identity** `holmes_id = f"{hostname}-{pid}-{uuid4[:8]}"` (`worker.py:88-90`) — unique across replicas/restarts.
- **Deferred activation** (`start`, `worker.py:127-159`): does NOT poll immediately. A verify thread calls `dal.is_realtime_enabled()` with exponential backoff; only on a definitive True does `_start_active_workers` spin up the executor (`CONVERSATION_WORKER_MAX_CONCURRENT`, default 5), the `RealtimeWorker`, the claim loop, and the `ToolCallWorker`. A definitive False shuts the worker down — Holmes never wastes load polling a project that doesn't support Realtime.
- **Capacity-aware claiming** (`worker.py:413-465`): `_free_claim_slots = MAX − in-flight`; claims ≤ free rows via `dal.claim_n_pending_conversations`; surplus stays `pending` for another replica. Freeing a slot always `_notify_event.set()`s to re-claim (backpressure release).
- **Per-turn reconstruction** (`_process_conversation`, `worker.py:611-734`): hydrates history + the latest user message from the event log (`_hydrate_task_from_events`, `:736-778`), resolves `user_id/user_email/request_source/...` with per-event-wins/Conversations-row-fallback semantics, honors a per-conversation `oauth_enabled=false` opt-out, and builds a `stream=True` `ChatRequest`.
- **Run & publish** (`_run_chat_and_publish`, `worker.py:804-970`): mirrors `server.py::chat()` streaming but hands raw `StreamMessage`s to a `ConversationEventPublisher` and maps the terminal event → conversation status.

### 11.2 ConversationEventPublisher (`conversations_worker/event_publisher.py`)

Consumes the `StreamMessage` generator and **batches** them into `ConversationEvents`
rows. Terminal events (`ANSWER_END`/`APPROVAL_REQUIRED`/`ERROR`) and `TOKEN_COUNT`
flush immediately; others flush on a ~1s interval. History-snapshot events flush
with `compact=True` (marking prior events superseded), with a sticky compact flag
across retries. On write failure it retains events in memory and retries; if the
terminal batch can't be saved it returns `None` so the worker marks the conversation
failed rather than falsely completed.

### 11.3 RealtimeWorker (`conversations_worker/realtime_manager.py`)

The only asyncio in the layer — a private event loop in one daemon thread owning all
Supabase Realtime plumbing. Two subscription modes (`CONVERSATION_WORKER_USE_REALTIME_BROADCAST`,
default Broadcast): a per-account/cluster **Broadcast** channel `holmes:submit:{account}:{cluster}`,
or **Postgres Changes** on the `Conversations` table. It routes `pending_conversations`
→ wake the conversation worker and `pending_tool_calls` → wake the tool-call worker.
It detects the realtime library's "silent WS death" window and force-reconnects with
backoff + fresh `dal.sign_in()`, refreshes the Supabase JWT every 60s, and injects a
custom-CA SSL context (the `websockets` client ignores `REQUESTS_CA_BUNDLE`).
**Realtime is a trigger, not a transport** — work items are always read from Postgres;
poll intervals are long (300s) when connected, short (30s) when not.

### 11.4 ToolCallWorker (`conversations_worker/tool_call_worker.py`)

Executes **cross-cluster** tool calls: a Holmes in cluster A asks relay's platform-mcp
to run a tool in cluster B; platform-mcp writes a `RemoteToolCalls` row and broadcasts.
This worker claims rows (its own pool, `TOOL_CALLER_MAX_CONCURRENT` default 10, so it
never starves user chats), runs **exactly one tool per row — no LLM loop** — and writes
`tool_response` + terminal status in one atomic RPC. Defense in depth: caller/executor
version must match, tool must belong to an `expose_remotely` non-core toolset, and only
pre-approved tools run (no remote approval round-trips). Results over 1MB are rejected;
over 100k chars are gzip+base64-compressed.

### 11.5 ScheduledPromptsExecutor (`scheduled_prompts/executor.py`)

Single-threaded, polling-only (no Realtime, no pool). One daemon thread claims a
scheduled run via `dal.claim_scheduled_prompt_run`, builds a **non-streaming**
`ChatRequest` (`request_type="scheduled_prompt"`), and calls the `chat` function with
a synthetic empty Starlette `Request`. **Adaptive polling**: 60s when the account has
scheduled prompts, 900s when idle. A `ScheduledPromptsHeartbeatSpan`
(`scheduled_prompts/heartbeat_tracer.py`) piggybacks on the pipeline's tracing hooks
to refresh `last_heartbeat_at` every 60s so a long run isn't reaped as stale.

### 11.6 Concurrency summary

| Component | Trigger | Thread(s) | Pool | Async? |
|---|---|---|---|---|
| Conversation claim loop | Realtime + poll | `conversation-claim-loop` | conversation pool (5) | No |
| RealtimeWorker | WebSocket | `realtime-manager` | — | **Yes** (private loop) |
| ToolCallWorker | broadcast + poll | `tool-call-claim-loop` | tool-call pool (10) | No |
| ScheduledPromptsExecutor | adaptive poll | one daemon | — (serial) | No |
| Per-turn tool fan-out | LLM tool_calls | ephemeral | `ThreadPoolExecutor(16)` | No |
| Toolset refresh | 5-min timer | `toolset-refresh` | — | No |

---

## 12. Cross-cutting concerns

- **Tool approval (human-in-the-loop)**: pending tool calls get a **signed HS256 token** bound to `{tool_call_id, tool_name, args_hash}` (`holmes/utils/approval_tokens.py`), minted at pause time (`tool_calling_llm.py:1412-1423`) and verified on resume (`:290-320`) — closing a forgery primitive (GHSA-6m4w-cmhp-f95f). Users always see a generic rejection message (anti-probing).
- **Repeated-call safeguard** (`safeguards.py`): refuses an identical tool call already made this session (safe because tools are read-only).
- **Tracing**: root span `holmesgpt.investigation` per request; child `gen_ai.chat` per LLM iteration; `holmesgpt.tool.<name>` per tool. OTel metrics for investigation count/duration/iterations and token usage (`otel_tracing.py`, `tracing.py`). Optional Braintrust + Sentry.
- **Usage recording** (`usage_recorder.py`): one `HolmesUsageEvents` row per turn — streaming records via a stream-wrapper's `finally`, sync path records inline; best-effort, never blocks the response.
- **Secrets & safety**: `SecretStr` credentials, `shlex.quote` param sanitization, ulimit memory guards, bashlex AST validation, `request_context` redacted from logs (`ToolInvokeContext.__str__`), read-only tools by design.

---

## 13. End-to-end walkthroughs

### 13.1 Synchronous HTTP chat

```
POST /api/chat {ask, stream:false}
 └─ server.chat()                                   server.py:499
    ├─ extract_passthrough_headers → request_context
    ├─ config.create_toolcalling_llm([CORE,CLUSTER])  config.py:575
    ├─ build_chat_messages(ask, history, ...)         conversations.py:46
    └─ request_ai.call(messages, request_context)     tool_calling_llm.py:575
       └─ loops call_stream():                        tool_calling_llm.py:1031
          ├─ compact_if_necessary()                   truncation/...
          ├─ llm.completion(messages, tools)          llm.py:648  → LiteLLM → provider
          ├─ ThreadPool(16): _invoke_llm_tool_call    tool_calling_llm.py:1295
          │   └─ tool.invoke() → StructuredToolResult  tools.py:353
          ├─ spill_oversized_tool_result()             tool_context_window_limiter
          └─ ANSWER_END
    → ChatResponse{analysis, conversation_history, tool_calls, metadata}
    → record_usage_event() (HolmesUsageEvents)         supabase_dal.py:765
```

### 13.2 Worker-driven chat (async, UI)

```
FE writes Conversations row + user_message event; broadcasts holmes:submit:{acct}:{cluster}
 └─ RealtimeWorker routes → conversation_worker._notify_event.set()
    └─ claim_loop → dal.claim_n_pending_conversations(holmes_id, free)  (row → running)
       └─ _process_conversation → hydrate from ConversationEvents
          └─ _run_chat_and_publish → request_ai.call_stream(...)
             └─ publisher.consume(stream) → dal.post_conversation_events (batched)
          └─ dal.update_conversation_status(completed/failed)
```

### 13.3 CLI ask

```
holmes ask "why is my pod crashing"
 └─ run() injects "ask"                               main.py:1084
    └─ ask() → Config.load_from_file                  main.py:296
       └─ create_toolcalling_llm([CORE,CLI])          config.py:575
          ├─ interactive → run_interactive_loop        interactive.py:2275
          │    bg thread: ai.call_stream → queue → AgenticProgressRenderer
          └─ non-interactive → ai.call → handle_result main.py:412
```

---

## 14. Extension points (for contributors)

| Want to add… | Do this |
|---|---|
| A new LLM/model | Add a `model_list.yaml` entry (`ModelEntry`, `extra="allow"` carries pricing/args) |
| A Python toolset | Subclass `Toolset` with a `CallablePrerequisite`; append to `load_python_toolsets` (`plugins/toolsets/__init__.py:100`) |
| A declarative toolset | Drop a `.yaml` with `YAMLTool` `command`/`script` entries |
| An issue source | Implement `SourcePlugin` + a `Config.create_*_source` factory + CLI wiring |
| A destination | Implement `DestinationPlugin` |
| A prompt section | Add a `PromptComponent` + a gated block in `generic_ask.jinja2` |
| Per-toolset LLM guidance | Set the toolset's `llm_instructions` (auto-stitched into the system prompt) |
| An output transformer | Register a `BaseTransformer` in `core/transformers/registry.py` |

---

## 15. Key design takeaways (senior lens)

1. **One loop to rule them all.** Every entry point (CLI, HTTP, worker, scheduler, remote) funnels into `ToolCallingLLM.call_stream`. This keeps behavior consistent and makes the streaming/approval/compaction logic a single well-tested surface.
2. **Streaming is iteration-granular, not token-granular.** The server streams agent *steps* (tool starts/results, AI messages), which is what makes the live "investigation in progress" UX and the pause/resume approval flow possible.
3. **The DB is the message bus.** No Celery/Redis — Postgres tables + Realtime pub/sub + atomic claim RPCs give horizontal scaling with optimistic locking (`assignee + request_sequence`) and no central coordinator. `ConversationReassignedError` is the elegant primitive that replaces distributed locks.
4. **Single-tenant pods, multi-tenant backend.** Each Holmes process is bound to one `account_id` from the Robusta token; RLS + SECURITY DEFINER RPCs enforce isolation at the DB, and the DAO never accepts a caller-supplied account.
5. **LiteLLM is the floor, not the ceiling.** `DefaultLLM` patches LiteLLM's real-world gaps: Anthropic image token counting, missing cost maps, silent 4096 truncation, provider-specific temperature/max_tokens sentinels, Gemini cache incompatibility, Robusta name rewriting.
6. **Context discipline is first-class.** Three independent mechanisms (conversation compaction, per-tool spill-to-disk, evidence truncation) plus output transformers keep petabyte-scale observability data out of the context window — the difference between a demo and a production SRE agent.
7. **Safety is layered.** Read-only tools, signed approval tokens, bashlex AST validation with fabricated-prefix detection, ulimit guards, repeated-call refusal, and log redaction — defense in depth around an agent that runs commands against production infrastructure.

---

*Generated from a full source exploration of the HolmesGPT codebase. All
`file:line` references point at the tree state on branch
`claude/ai-agents-codebase-review-7ts2lv`.*
