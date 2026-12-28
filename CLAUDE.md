# Langfuse Observability for Claude Code

Self-hosted observability that captures Claude Code CLI interactions via the `Stop` hook.
Sends prompts, responses, tool calls, tokens, latency, and cost to a local Langfuse instance.

## Repository Rules

- **No personal information in committed files.** Never include absolute paths containing usernames (e.g. `/home/<user>/...`), real email addresses, or other personally identifiable information in any file that will be committed. Use generic placeholders like `<REPO_ROOT>`, `/path/to/...`, or `~` instead.
- **`docs/` is gitignored.** Plans and specs live locally only — never commit or track files under `docs/`.

## Quick Reference

```bash
# Start services
docker compose up -d

# Stop services (preserves data)
docker compose down

# Reset all data
docker compose down -v

# View hook logs
tail -f ~/.claude/langfuse-hook.log

# Re-ingest all sessions (LOCAL stack — reads keys from this checkout's .env).
# Delete first: Langfuse v4 keeps every export of a span, so re-sending a
# session that is still there doubles its cost. Deletes are asynchronous —
# wait until the traces are gone from the UI (typically <15 min) before --reprocess.
PK=$(grep '^LANGFUSE_INIT_PROJECT_PUBLIC_KEY=' .env | cut -d= -f2)
SK=$(grep '^LANGFUSE_INIT_PROJECT_SECRET_KEY=' .env | cut -d= -f2)
LANGFUSE_PUBLIC_KEY=$PK LANGFUSE_SECRET_KEY=$SK python3 langfuse-hook.py --delete-traces
LANGFUSE_PUBLIC_KEY=$PK LANGFUSE_SECRET_KEY=$SK python3 langfuse-hook.py --reprocess

# Re-ingest all sessions (REMOTE stack, e.g. Pi — copy host+keys from the Stop hook
# command in ~/.claude/settings.json; the local .env does NOT hold the remote keys)
export LANGFUSE_HOST=http://<remote-ip>:3100 LANGFUSE_PUBLIC_KEY=pk-lf-... LANGFUSE_SECRET_KEY=sk-lf-...
python3 langfuse-hook.py --delete-traces   # then wait for the deletes
python3 langfuse-hook.py --reprocess

# Send what ended sessions still hold back (hourly timer; see "Catch-up" below).
# Host and keys from the Stop hook command, as for a remote --reprocess.
python3 langfuse-hook.py --catch-up
```

> **Reprocessing against a remote stack:** `--delete-traces` and `--reprocess` take
> their target from `LANGFUSE_HOST` (default `http://localhost:3100`) and their
> credentials from the environment — they never read `.env`. Omitting `LANGFUSE_HOST` on
> a remote deployment sends everything to localhost and fails with `Connection refused`
> for every session. The remote instance also has its **own** project keys: the `.env`
> in this checkout belongs to the local stack and will not authenticate against the
> remote one. Always source both host and keys from the `Stop` hook command in
> `~/.claude/settings.json`. Run it from the **main checkout**, not a worktree — `.env`
> is gitignored and absent from worktrees.

- **Dashboard**: http://localhost:3100
- **Hook log**: `~/.claude/langfuse-hook.log` (auto-rotates at 10 MB)
- **State files**: `~/.claude/langfuse-state/<session_id>.offset` (parent: line offset + number of turns sent), `<session_id>.subagents.json` (subagents), `<session_id>.lock` (per-session `flock`: fires of one session run one at a time, waiting up to `SESSION_LOCK_TIMEOUT_S = 180`; needed because the hook runs `"async": true`), `<session_id>.continuation.json` (the session this one continues and what it copied from it, resolved once; `{"predecessor": ""}` for most sessions; kept by `--delete-traces`, since it records facts about transcripts)

### Reading the send result

The hook sends over **OTLP** (`POST /api/public/otel/v1/traces`, header
`x-langfuse-ingestion-version: 4`) — Langfuse v4 retires the legacy
`/api/public/ingestion` batch API (Cloud sunset 2026-11-16; self-hosted `legacy` write
mode is removed in an upcoming major). `langfuse_otlp.py` translates the hook's
internal trace / generation / span dicts into OTLP spans with the `langfuse.*`
attributes Langfuse maps natively; scores go separately to `POST /api/public/scores`.

**Langfuse v4 keeps every export of a span** — it does not deduplicate a re-sent span
ID. So each fire's spans go in **one gzipped request** (they land whole or not at all)
and are sent exactly once. `send_to_langfuse` returns whether the caller may advance
the session state:

| outcome | statuses | returns | effect |
|---|---|---|---|
| delivered | 2xx | `True` | state advances |
| permanent | 400 / 413 / 422 | `True` + `[ERROR] Langfuse rejected …` | spans dropped loudly, state advances |
| transient | 401 / 403 / 408 / 429 / 5xx / network | `False` | state held, whole batch retried next fire |

Langfuse answers a **structurally** malformed export (missing span/trace IDs,
attributes not a KeyValue list) with a whole-batch 400 and an explanation (read from
its source, `processOtelIngestion.ts`). Anything else gets a 200 and is processed
asynchronously — **semantic problems are never reported back**, so check a trace in the
UI after changing the attribute mapping. Scores are sent only after the spans landed;
they upsert by id and are recomputed every fire, so a failed score logs `[WARN]` and
does not hold the spans back.

## Architecture

```
Claude Code CLI
    | Stop        — a turn finished
    | StopFailure — a turn ended in an API error (Stop does not fire)
    | SessionEnd  — last chance for an unfinished final turn
    v
langfuse-hook.py ── OTLP spans ──> /api/public/otel/v1/traces
                 └─ session scores ─> /api/public/scores
                                  |
                    PostgreSQL, ClickHouse, Redis, MinIO
```

All services bound to `127.0.0.1` only. API key never leaves the machine.

## Tech Stack

- **Hook script**: Python 3.14+ (CI runs on 3.14 and 3.15), stdlib only (zero external deps)
- **Backend**: Langfuse v4 (web + worker), PostgreSQL 18, ClickHouse 26, Redis 8, MinIO. The hook needs only the OTLP endpoint and the scores API, so the stack can run `LANGFUSE_MIGRATION_V4_WRITE_MODE=events_only`
- **Deployment**: Docker Compose (6 services)
- **Setup**: `./setup.sh` (generates secrets, starts containers, configures hook)

## Project Structure

```
langfuse-hook.py                 # Core hook script - parses transcripts, sends to Langfuse
langfuse_otlp.py                 # Hook events -> OTLP/JSON export (langfuse.* attributes), scores split out
langfuse_common.py               # Redaction, logging, auth header, atomic writes
docker-compose.yml               # Full Langfuse stack (6 services)
clickhouse/config.d/
  z_system_logs.xml              # Caps ClickHouse's own system.* log tables (Langfuse never reads them)
setup.sh                         # One-command setup (generates .env, starts services, configures hook)
.env.example                     # Template for environment variables
.env                             # Generated secrets (gitignored)
tools/
  check_pricing_drift.py         # Compares hardcoded pricing against a public feed (manual/CI, never run by the hook)
  audit_costs.py                 # Cost audit: independent recount, Claude Code's cost-state, stored Langfuse cost
  cost_diff.py                   # What two hook versions bill for the same local transcripts (run before cost PRs)
  make_cost_golden.py            # Scrubs real sessions into tests/golden cases; --update re-pins expected billing
  render_env.py                  # setup.sh: fills the .env template literally (no sed), escapes $ for compose
  configure_hooks.py             # setup.sh: registers langfuse-hook.py on Stop + StopFailure + SessionEnd (async)
tests/
  test_langfuse_hook.py          # Core hook unit tests
  conftest.py                    # Redirects LANGFUSE_HOOK_LOG so tests never touch the real log; repo root on sys.path
  helpers.py                     # Readers for a sent batch: turn traces, session score / rollups
  test_otlp.py                   # Event -> OTLP span translation (IDs, attributes, trace attrs on the root)
  test_send.py                   # One gzipped OTLP request per fire; status handling; scores after spans
  test_pricing_drift.py          # Pricing drift-checker tests (offline, synthetic feeds)
  test_audit_costs.py            # Each audit check fires on its failure and stays quiet otherwise
  test_cost_diff.py              # tools/cost_diff.py
  test_cost_check.py             # Live cost_check: overcount, unreconciled, duplicate billing
  test_cost_goldens.py           # The hook bills exactly what each tests/golden case pins
  golden/<case>/                 # Scrubbed real sessions (projects/ + expected.json), see Cost guardrails
  test_thinking_tokens.py        # output_tokens_details.thinking_tokens capture + rollup
  test_prompt_provenance.py      # origin.kind / promptSource / turnCompanion capture
  test_prompt_provenance_fallback.py  # shape-based classification of untagged prompt entries
  test_tool_denials.py           # toolDenialKind capture; denials kept out of tool_error_rate
  test_file_history_delta.py     # file-history-delta rollup (edits, distinct files, versions)
  test_log_isolation.py          # LOG_FILE env override + production-log isolation
  test_hook_scores.py            # Session score classifier tests
  test_tag_cleanup.py            # Tags carry signal only (+ title: pick-list); queued prompts = typed prompts that waited
  test_subagent_tracking.py      # Subagent cost tracking tests
  test_subagent_resume.py        # Background subagents resumed after their parent turn was sent
  test_subagent_identity.py      # subagent_id = owner, spawned_agent_* on Agent spans, at every depth
  test_session_rollups.py        # Session rollups cover the whole session; each turn sent once; unfinished turns held
  test_turn_merging.py           # Consecutive user entries before a reply form one turn
  test_session_lock.py           # Per-session lock for overlapping (async) fires
  test_lost_final_turns.py       # Stop waits for the final reply's flush; --catch-up
  test_cli_signals_2_1_300.py    # cost-state, async hook responses, rate limits, scheduled tasks, continued-in, relocated
  test_fork_context_copy.py      # A fork's copy of its spawning message is billed once, by the spawner
  test_split_message_usage.py    # A message whose entries span two turns is counted once
  test_continued_sessions.py     # A continued session's copy of its predecessor is sent and billed once
  test_mixed_model_turns.py      # A turn answered by several models prices each model's share at its rates
  test_dotted_model_ids.py       # claude-opus-4.8 (gateway spelling) bills exactly like claude-opus-4-8
  test_robustness.py             # Atomic state writes, logged crashes
  test_delete_traces.py          # --delete-traces (every per-turn trace, the old session trace, session scores)
  test_setup_tools.py            # tools/render_env.py and tools/configure_hooks.py
```

## Running Tests

Use `uv` to run tests (handles virtualenv and dependency resolution automatically):

```bash
uv run pytest tests/ -v              # Run all tests
uv run pytest tests/test_subagent_tracking.py -v  # Run specific test file
uv run pytest tests/ -k "subagent" -v  # Run tests matching pattern
```

## Code Conventions

- **No external Python dependencies** - stdlib only (urllib, json, gzip, base64, uuid, pathlib)
- Constants at top of `langfuse-hook.py`: `MAX_TEXT=10000`, `MAX_TOOL_IO=5000`. Log rotation threshold: `MAX_LOG_BYTES=10MB` in `langfuse_common.py`
- `LOG_FILE` honours the `LANGFUSE_HOOK_LOG` env var, defaulting to `~/.claude/langfuse-hook.log`. `tests/conftest.py` sets it to a temp dir — **without that, a `pytest` run appends fixture sessions to the production log and its tail can no longer be trusted for live diagnosis.** Because `LOG_FILE` is evaluated at import time, the override must be set before the hook module is imported.
- Secret redaction via `SECRET_PATTERNS` regex list before any data leaves the machine
- Session IDs sanitized via `sanitize_id()` to prevent path traversal
- State files are written with `atomic_write_text()` (temp file + `os.replace`), so a crash mid-write cannot truncate an offset back to 0
- The hook wraps its entry point: an unexpected exception is logged as `[ERROR] … crashed` with its traceback instead of vanishing to stderr. `--reprocess` logs and skips a failing session rather than aborting the run
- Incremental processing: state files track the processed line offset and the number of turns sent per session. A fire with no new lines sends nothing (unless it is a `SessionEnd`)
- **One trace per turn, sent once.** Each finished turn is its own trace (`id = uuid5(session:turn:<index>).hex`), grouped by `session.id`. Every turn but the last is finished; the last is finished when its reply ended for a terminal reason (`TERMINAL_STOP_REASONS`: `end_turn`, `stop_sequence`, `max_tokens`, `refusal`) — on a Stop fire the turn that just ended has one. Otherwise it is held for a later fire: an async fire can read the transcript after a queued prompt has already opened the next turn. `SessionEnd` and `--reprocess` of a transcript idle > `REPROCESS_IDLE_S` (1 h) send it anyway (`complete_turn_count`)
- **The final turn needs two safety nets** (added 2026-11-10). Claude Code can run the async Stop hook *before* it has flushed the reply that ended the turn: three sessions' fires stopped reading 1–2 lines short of the final `end_turn` entries, held the turn, and lost it ($10.90). And the async `SessionEnd` fire does not complete for interactive sessions: none of 7 `/exit`s (CC 2.1.310–2.1.322) logged a line, and all 33 interactive sessions ended 2026-10-27..11-10 still had their exit-time `cost-state` unread (6 also an unsent reply). The ones that were read are scripted `sdk-cli` runs, which send `SessionEnd` synchronously (README Gotchas). So:
  - a `Stop` fire first waits (`wait_for_final_reply`, up to `STOP_FLUSH_WAIT_S` = 5 s; the hook is async, so nobody waits on it) until the transcript tail's last main-thread reply has a terminal `stop_reason`. A timeout (a queued prompt already opened the next turn) is logged and the fire goes ahead as before. `StopFailure` does not wait.
  - `--catch-up` sends, with `final=True`, every session that neither it nor its subagents has written for `REPROCESS_IDLE_S` and whose saved line offset is behind its line count (or that has no state). Nothing to do costs one stat and one line count per transcript (~0.5 s for 110), no request. An hourly systemd user timer runs it (see Catch-up timer below)
- **Every session rollup covers the whole session.** Each fire reads the transcript once, builds every turn and recomputes all session rollups from all of them; they ride on the session-level `session_cost_usd` score, which upserts by id. A rollup built from only the new lines would overwrite the session's numbers with one fire's worth
- `system/turn_duration` is written *after* the Stop hook runs, so a live fire usually misses it; it is captured when already present (re-ingest) and rolled up in `active_duration`
- Deterministic IDs (UUID5 → hex trace/span IDs in `langfuse_otlp`) make a re-ingest after `--delete-traces` reproduce the same traces

## Key Data Flow

1. Parse JSONL transcript from `~/.claude/projects/<project>/<session>.jsonl`
2. Group messages into user->assistant turns, extract tool calls. Consecutive user
   entries with no reply between them are **one** turn: a slash command is written as a
   `<command-name>` entry plus an `isMeta` expansion, and a prompt with an image as the
   text plus an `isMeta` "[Image: ...]" entry. The turn starts at the last of them, so
   TTFT is measured from the input the reply answers
3. Deduplicate streaming updates (one usage per `message.id`, from the **last** entry. Main-thread entries carry identical usage, but subagent transcripts write a running `output_tokens` count on early entries, without `speed`, `server_tool_use` or `output_tokens_details`. Taking the first entry counted subagent output ~10x low until 2026-10-12). A message also counts **once across turns**, in the turn it started in: when it calls Skill (or reads an image) and then another tool, the skill body (or `[Image: ...]` note) is an `isMeta` user entry written between its entries and opens a new turn, so its id is in both turns. Until 2026-10-18 both turns billed it (8 local transcripts, $2.40)
4. Compute usage (tokens), latency, TTFT, cost
5. Build events for the finished, not-yet-sent turns (turn trace -> generation -> tool spans -> subagent generations), plus the session scores
6. Translate to OTLP (`langfuse_otlp.build_export`), POST one gzipped export, then the scores; save state

## Cost Model

Pricing is model-aware (per 1M tokens). Source: [platform.claude.com/docs/en/about-claude/pricing](https://platform.claude.com/docs/en/about-claude/pricing) (last verified 2026-12-25).

| Model | Input | Output | Cache Read | Cache Write 5m | Cache Write 1h |
|-------|-------|--------|------------|----------------|----------------|
| Fable 5.2 / Mythos 5.2 | $8.00 | $40.00 | $0.20 | $10.00 | $16.00 |
| Fable 5.1 / Mythos 5.1 | $10.00 | $50.00 | $0.25 | $12.50 | $20.00 |
| Fable 5 / Mythos 5 | $10.00 | $50.00 | $1.00 | $12.50 | $20.00 |
| Opus 5.6 / 5.5 | $4.00 | $20.00 | $0.20 | $5.00 | $8.00 |
| Opus 5 / 4.8 / 4.7 / 4.6 / 4.5 | $5.00 | $25.00 | $0.50 | $6.25 | $10.00 |
| Opus 4.1 / 4.0 (legacy) | $15.00 | $75.00 | $1.50 | $18.75 | $30.00 |
| Sonnet 5.6 / 5.5 | $2.00 | $10.00 | $0.10 | $2.50 | $4.00 |
| Sonnet 5 | $2.00 | $10.00 | $0.20 | $2.50 | $4.00 |
| Sonnet 4.6 / 4.5 / 4 | $3.00 | $15.00 | $0.30 | $3.75 | $6.00 |
| Haiku 5.5 (prompt ≤ 100K) | $0.10 | $0.50 | $0.01 | $0.125 | $0.20 |
| Haiku 5.5 (prompt > 100K) | $0.50 | $2.50 | $0.05 | $0.625 | $1.00 |
| Haiku 4.5 | $1.00 | $5.00 | $0.10 | $1.25 | $2.00 |
| Haiku 3.5 | $0.80 | $4.00 | $0.08 | $1.00 | $1.60 |
| Haiku 3 (deprecated) | $0.25 | $1.25 | $0.03 | $0.30 | $0.50 |

**Sonnet 5 is flat $2/$10.** It launched at $2/$10 billed as "introductory through 2026-08-31", with a step-up to $3/$15 on 2026-09-01. Anthropic cancelled the step-up and made $2/$10 the standard price (pricing page, verified 2026-09-23). The date switch (`SONNET5_INTRO_END`) was removed; `calculate_turn_cost` keeps its `turn_start_time` parameter for any future date-aware pricing window. Sonnet 5.5 launched at the same $2/$10 (verified 2026-10-01), but its cache reads are **0.05x** input ($0.10), like Opus 5.5 — the hook billed them at $0.20 until 2026-10-09, so Sonnet 5.5 traces ingested before then overstate cache-read cost 2x until reprocessed. All Sonnet 4.x and earlier versions are flat $3/$15.

**Haiku 5.5** (`claude-haiku-5-5`, default Haiku since CC 2.1.293) is priced by **prompt length per request**: a request whose prompt (input + cache reads + cache writes) is over 100,000 tokens pays the higher rates for *all* its tokens, output included, even when part of the prompt is a cache hit. Because a turn sums several API requests, the tier cannot be decided from turn totals: `build_turns` puts each request over `LONG_CONTEXT_THRESHOLD` into a per-turn `usage_long` bucket (and counts them in `long_context_requests` metadata), and `calculate_turn_cost(long_context_usage=...)` bills that part at `_LONG_CONTEXT_RATES`. Models without an entry there ignore the bucket. Data residency 1.1x applies to both tiers; no fast mode.

**Fable 5.1 / Mythos 5.1** cache reads are $0.25 (0.025x input), not the $1.00 of Fable 5 / Mythos 5. Other rates are identical. **Fable 5.2 / Mythos 5.2** (`claude-fable-5-2`, default Fable since CC 2.1.321) drop to $8/$40 with cache reads $0.20 (also 0.025x). Until 2026-11-10 the hook billed 5.2 at $0 + `[WARN]`; no local transcript had used it yet.

**Opus 5** (`claude-opus-5`) bills at the same $5/$25 schedule as Opus 4.8 — a drop-in
upgrade on price. It is a **separate rate-limit bucket** from the combined Opus 4.x pool,
which matters for capacity planning but not for cost. **Mythos 5** (`claude-mythos-5`,
Project Glasswing) is Fable 5's sibling: identical pricing and API surface, different ID —
`calculate_turn_cost` matches `mythos` alongside `fable` so the invitation-only
`claude-mythos-preview` resolves too.

**Opus 5.5** (`claude-opus-5-5`) is **cheaper** than Opus 5: $4/$20, cache read $0.20. The
cache reads are **0.05x** input (not 0.1x); cache writes $5 / $8. Same tokenizer as Opus 5, so token counts are comparable. Its
**default effort is `medium`** (Opus 5: `high`), which is why `cost_by_model` splits by effort.
Opus IDs resolve through `_opus_family()`, which parses `opus-<major>[-<minor>]` and treats an
8-digit group as a date snapshot. It replaced substring matching: `"opus-5" in m` also
matched `claude-opus-5-5` and billed it at $5/$25. An unknown minor (e.g. `claude-opus-5-7`)
now hits the `[WARN]` + `$0` path instead of inheriting its predecessor's rate.
Both parsers first run `_normalise_model_id()`, which writes a dot between two digits as a
dash: LLM gateways send `claude-opus-4.8`. Until 2026-11-04 `claude-opus-5.5` parsed as Opus 5
($5/$25), `claude-sonnet-5.5` as Sonnet 5 (cache reads 2x) and `claude-opus-4.8` /
`claude-haiku-5.5` as unrecognised ($0). Provider prefixes (`us.anthropic.`) keep their dots.
Sonnet, Haiku, Fable and Mythos work the same way: `_model_family()` parses both the
`claude-sonnet-4-5` and the Claude-3-era `claude-3-5-sonnet` schemes, and the result is
looked up in `_SONNET_RATES` / `_HAIKU_RATES` / `_TOP_TIER_RATES`. `claude-sonnet-6` or
`claude-haiku-6` therefore warn instead of silently billing at a neighbour's rate.

**Opus 5.6 / Sonnet 5.6** (`claude-opus-5-6`, `claude-sonnet-5-6`, default Opus and Sonnet since
CC 2.1.354) cost exactly what Opus 5.5 / Sonnet 5.5 do, including the 0.05x cache reads, the 1.1x
US data residency and, for Opus, 2x fast mode ($8/$40). Until #77 was merged on 2026-12-28 the hook billed both at
$0 + `[WARN]`: Opus 5.6 turns ingested from 2026-12-22 until a checkout pulled it are stored at $0
until their session is deleted and re-sent. `audit_costs.py` repeats the `[WARN]` as a finding, but its weekly run was the day
before the first 5.6 turn. `opus_5_5_savings` still counts Opus 5.5 turns only.

**New-tokenizer note:** Opus 4.7+, Fable 5, **and Sonnet 5 / 5.5** ship a new tokenizer that produces ~30% more tokens for the same input text vs. prior models (Sonnet 4.6 and earlier keep the old tokenizer). Per-token rates are unchanged, but absolute session cost for equivalent workloads is meaningfully higher — the extra cost comes from token *counts* (already in `usageDetails`), not the rate table.

Cache write cost is split by tier when `cache_5m` / `cache_1h` are available in `usageDetails`; otherwise all cache_create is billed at the 5m rate.

**A turn answered by more than one model is priced per model.** Some Opus turns carry a few Haiku messages; the turn's `model` (and the generation's) is the last one that answered. `build_turns` keeps each model's share in `usage_by_model` (only when there are several) and `price_turn` bills each share at its own rates; `cost_by_model` counts the turn under each model with its share. Until 2026-10-24 the whole turn was billed at the last model (2 local sessions, $0.36 over), found by `tools/audit_costs.py`'s recount. Speed and `inference_geo` stay turn-level (last non-empty wins): the recount, which prices them per message, agrees on every local session.

**Extended-thinking tokens are NOT a separate billing category.** `usage.output_tokens_details.thinking_tokens` is a breakdown *inside* `output_tokens`, billed at the plain output rate. It is reported as the `output_thinking` line in `usageDetails` and rolled up in the session rollup `thinking` (`{total_thinking_tokens, total_output_tokens, share_of_output, turns_with_thinking, max_thinking_tokens}`) purely for analytics — never added to a cost total, and `calculate_turn_cost` does not take it as an input. It answers "what is the effort level actually buying", which the `effort_level` tag alone cannot. Note the token *count* is present even though CC has stripped thinking *text* from transcripts since v2.1.112.

### Pricing Multipliers

These stack multiplicatively on the base rates above (and apply uniformly across input, output, cache read, and cache write tiers):

- **Fast mode (`speed="fast"`)**: per-model premium — **2x** on Opus 5.6 / 5.5 ($8/$40), Opus 5 and Opus 4.8 ($10/$50), **6x** on Opus 4.6 / 4.7 ($30/$150). Opus 4.5 and Sonnet/Haiku are ineligible and keep base rates. Multipliers live in `FAST_MODE_MULTIPLIERS` in `langfuse-hook.py`.
  - On the Claude API, the Opus models with fast mode are now **Opus 5.5 and Opus 5 only**. Opus 5.6 has it only on Google Cloud (checked 2026-12-28). On the Claude API and subscriptions, new Claude Code sessions with fast mode on start on Opus 5.5, but a session where Opus 5.6 is picked, and any background session, runs at standard speed — `speed="fast"` on Opus 4.7 returns an API error, and the Opus 4.6 `-fast` model ID was retired (requests silently fall back to standard). The 4.6/4.7 entries stay in the table on purpose: turns recorded while fast mode was live on those generations *were* billed at 6x, and reprocessing must keep billing them that way.
  - **Opus 4.8 fast mode is deprecated** (2026-10-30) and **removed 2026-11-30** (CC 2.1.316 changelog): after that, `speed="fast"` on Opus 4.8 returns an error, with no fallback to standard. Keep its 2x entry for the same reason as 4.6/4.7.
- **Fable / Mythos**: fast mode on **5.2 only**, 2x ($16/$80). Fable 5 / 5.1 and Mythos 5 / 5.1 have no `/fast` variant. Every Fable/Mythos version accepts `inference_geo` (data-residency page, Messages API row, verified 2026-11-10) and pays the 1.1x; the hook skipped it until then.
- **Data residency (`inference_geo="us"`)**: 1.1x on Opus 4.6+ (including Opus 5, 5.5 and 5.6) / Sonnet 4.6+ (including Sonnet 5, 5.5 and 5.6) / Haiku 5.5 (both prompt-length tiers) / every Fable and Mythos. Other models do not support the `inference_geo` parameter; multiplier is not applied.
- **Fast + US-geo stack**: 2x × 1.1x = 2.2x (Opus 5.6 / 5.5 / 5 / 4.8, Fable/Mythos 5.2); 6x × 1.1x = 6.6x (Opus 4.6/4.7).

### Server-side Tool Billing

- **Web search**: $0.01 per request (`$10 / 1,000 searches`). Billed via `costDetails.web_search` line item using `web_search_requests` from `usage.server_tool_use`. Added to turn total. **Claude Code's WebSearch tool does not show up here:** the search runs in a separate Haiku request that the transcript never records, so the main thread's `web_search_requests` is 0 and the fee is only in cost-state (`cli_cost_state.side_model_cost_usd`).
- **Web fetch**: free (token cost only).
- **Code execution**: $0.05/container-hour after 1,550 free hours/org/month. Not currently emitted by Claude Code; not billed.

**Keeping prices up to date:** Pricing is hardcoded in `calculate_turn_cost()` (`langfuse-hook.py`). When Anthropic releases new models or changes prices, update that function and the table above. Unknown models return $0 and emit a `[WARN]` in `langfuse-hook.log` — that's the signal to update. We send explicit costs rather than relying on Langfuse's built-in model table because Langfuse's table lags new model releases by days/weeks.

Two signals catch pricing staleness, and they fail differently:

| Signal | Catches | Misses |
|--------|---------|--------|
| `[WARN] unrecognised … model` in the hook log | A **new** model ID (cost shows as $0 — loud) | A **rate change** on a model already in the table |
| `tools/check_pricing_drift.py` | Rate changes on `MODELS`, **and** any current first-party (`litellm_provider: anthropic`) feed model the hook prices at $0 (reported `NEW`) | Multipliers, intro-window boundaries, server-tool rates |

```bash
python3 tools/check_pricing_drift.py            # exit 1 on drift
python3 tools/check_pricing_drift.py --json     # machine-readable
python3 tools/check_pricing_drift.py --feed /path/to/local.json
```

The script probes `calculate_turn_cost()` itself (so it cannot drift from the code it
validates) across all five billed axes — input, output, cache read, cache write 5m,
cache write 1h — and diffs them against LiteLLM's community price map. Models absent from
the feed (e.g. Mythos 5) report `SKIP`, not a failure.

**The feed is a tripwire, not a source of truth.** It is community-maintained and can
itself be wrong or stale. A `DRIFT` result means *go read
platform.claude.com/docs/en/about-claude/pricing and decide* — never paste feed numbers
into `calculate_turn_cost()` unverified.

**Why the hook does not fetch prices at runtime:** the hook is deliberately offline
(stdlib only, fire-and-forget, no network on the Stop path). Live lookups would add
latency to every turn, make cost depend on a third party's uptime, and silently re-bill
historical turns whenever an upstream entry changed — and a wrong feed entry would produce
confidently wrong costs, where today an unknown model produces an obvious `$0` plus a
`[WARN]`. Any date-aware pricing window needs the rate that applied *at the turn's
timestamp*; a live feed only ever carries today's rate.

### Cost guardrails

Rates are checked by `check_pricing_drift.py`; **counting** is checked by
`tools/audit_costs.py`. Every past miscount (subagent output ~10x low, continued
sessions and split messages billed twice) was a counting bug found by accident. The
audit runs three checks and exits 1 on any finding:

| Check | Compares | Catches |
|-------|----------|---------|
| Recount | the hook (dry run) vs a naive second count: one usage per `message.id` (last entry) across **all** transcripts, owned by the first writer (`continued-in` decides a continuation's copy) | a message billed twice or dropped; a turn priced at the wrong model |
| cost-state | per-model recount tokens vs Claude Code's own `cost-state`, via the hook's `check_cost` | overcount: transcript above the CLI (> `OVERCOUNT_TOLERANCE_USD`); undercount: CLI output beyond what its unrecorded side calls explain (`SIDE_CALL_OUTPUT_ALLOWANCE`) |
| Langfuse (`--langfuse`) | stored per-session `totalCost` (metrics API) vs a fresh hook run | spans exported twice, turns never sent |

```bash
python3 tools/audit_costs.py                              # recount + cost-state
python3 tools/audit_costs.py --langfuse --from-settings   # + stored cost; host/keys from the Stop hook
python3 tools/cost_diff.py                                # origin/main vs this checkout, per session
```

- **Any PR that touches usage, turn building or pricing** runs `tools/cost_diff.py`
  and pastes its summary into the PR body. Every changed session must be one the
  change intends; an unexplained delta blocks the merge. Then `audit_costs.py` must
  still pass.
- The undercount allowances were fitted on the 2026-10 history (93 sessions): a session
  with no side calls matched the CLI within 8 output tokens. Sessions with partially
  recorded subagent messages are not checked for undercount (their output is a known
  lower bound, tag `subagent-usage-partial`).
- Both sides of the recount price with `calculate_turn_cost`, so the recount does not
  validate rates — only what gets counted, and at which model.
- **The hook runs the same cost-state check live** on its own tokens (parent +
  subagents) whenever the transcript holds a whole-session cost-state (a `SessionEnd`
  fire or `--reprocess`), and checks that no API message is billed by more than one of
  the parent and its subagents. Results: session rollup `cost_check`, tags
  `cost-overcount` / `cost-unreconciled` / `duplicate-billing`, a `[WARN]` in the hook
  log, and the score `cost_residual_usd`. Over the 2026-10 history: 62 sessions `ok`,
  15 `output-lower-bound`, the rest unchecked (continuation, partial cost-state, no
  cost-state yet); no tags raised, the closest `ok` session at 56% of its allowance.
- **CI pins real sessions.** `tests/golden/<case>/` holds real transcripts scrubbed by
  `tools/make_cost_golden.py` down to what billing reads: entry types and order, message
  ids, models, usage, tool names and subagent links. Every id is re-hashed with a
  random salt that is not stored, timestamps are shifted to start at 2026-01-01, and all
  text is replaced. The tool refuses a case if any free text survives, or if the scrubbed
  copy bills differently from the original. `tests/test_cost_goldens.py` asserts the
  hook bills exactly what `expected.json` pins and that the recount agrees. Cases:
  continued session, forked subagents, partially recorded subagent output, Haiku 5.5
  long prompts, a split message, a mixed-model turn. The hook from before #62/#63 fails
  three of them. When a change moves a pinned number on purpose, explain it in the PR
  (cost_diff), then run `python3 tools/make_cost_golden.py --update`. **The repo is
  public:** review a new case's files before committing it.
  ```bash
  python3 tools/make_cost_golden.py <case> <session-id> [<session-id> ...] --why "what it covers"
  ```
- **Rates are checked weekly** by `.github/workflows/pricing-drift.yml` (Mondays, plus
  manual dispatch), which runs `check_pricing_drift.py`; GitHub emails on a failed run.
- **Weekly local run:** a systemd user timer runs the full audit against the deployed
  stack and notifies on exit 1 or 2 (the units live in `~/.config/systemd/user`, not in
  this repo):
  ```ini
  # langfuse-cost-audit.service (+ a .timer with OnCalendar=Mon *-*-* 09:30, Persistent=true)
  [Unit]
  OnFailure=langfuse-cost-audit-notify.service   # notify-send -u critical ...
  [Service]
  Type=oneshot
  ExecStart=/usr/bin/python3 %h/<REPO_ROOT>/tools/audit_costs.py --langfuse --from-settings
  ```
- **Catch-up timer:** a second systemd user timer runs `--catch-up` hourly, with the host
  and keys taken from the Stop hook command in `~/.claude/settings.json`
  (`tools/catch_up.sh`). Units, also in `~/.config/systemd/user`:
  ```ini
  # langfuse-catch-up.service (+ a .timer with OnCalendar=hourly, Persistent=true)
  [Service]
  Type=oneshot
  ExecStart=/bin/sh %h/<REPO_ROOT>/tools/catch_up.sh
  ```
- The Langfuse check skips sessions written to in the last hour and needs the stored
  sessions to fit one metrics query (1,000 rows over the local transcripts' window).

### AWS Bedrock Pricing (reference)

Claude Code sessions routed through AWS Bedrock carry provider-prefixed model IDs
(`anthropic.claude-*`, `us.anthropic.claude-*`, `eu.anthropic.claude-*`,
`global.anthropic.claude-*`). The family parsers in `calculate_turn_cost`
(`_opus_family` / `_model_family`) already bill these at the **base** first-party rate (e.g. `anthropic.claude-opus-4-8`
→ $5/$25).

Bedrock list price matches the first-party Anthropic API for the same model. The
price axis on Bedrock is **endpoint type, not geography** — EU and US base rates are
identical (verified on the AWS Bedrock pricing page, June 2026: Claude 3.5 Sonnet
shows $6/$30 across both US East and Europe regions). Cross-region inference
(geo/regional `us.`/`eu.` endpoints) adds a **+10%** premium over the global
endpoint; the premium is the same for US and EU.

| Model | First-party API ($/1M in / out) | Bedrock global | Bedrock US/EU geo (`us.`/`eu.`, +10%) |
|-------|----------------------------------|----------------|----------------------------------------|
| Fable 5 | $10 / $50 | not on Bedrock | — |
| Opus 5.5 | $4 / $20 | unverified | unverified |
| Opus 5 | $5 / $25 | $5 / $25 | $5.50 / $27.50 |
| Opus 4.8 / 4.7 / 4.6 | $5 / $25 | $5 / $25 | $5.50 / $27.50 |
| Sonnet 5.5 / 5 | $2 / $10 | unverified | unverified |
| Sonnet 4.x | $3 / $15 | $3 / $15 | $3.30 / $16.50 |
| Haiku 5.5 | $0.10 / $0.50 (≤100K) | unverified | unverified |
| Haiku 4.5 | $1 / $5 | $1 / $5 | $1.10 / $5.50 |

**Known gap (not coded):** the +10% geo premium is **not** auto-applied — Claude Code
transcripts do not expose the Bedrock endpoint type, so the matcher cannot tell a
global call from a geo call and bills both at base. Fable 5 is not yet available on
Bedrock. Canonical source: aws.amazon.com/bedrock/pricing (verified June 2026).
Opus 5 ships on Bedrock as `anthropic.claude-opus-5` (plus `us.`/`eu.`/`au.`/`jp.`
geo prefixes); `_opus_family()` bills all of them (and `anthropic.claude-opus-5-5`) at
the first-party base rate. The Bedrock rates for Opus 5.5, Sonnet 5.5 and Sonnet 5 have not been
checked against aws.amazon.com/bedrock/pricing.

## Tags and Metadata

> Transcript-field coverage verified against Claude Code **v2.1.295** (2026-10-09) by a
> **census of real transcripts** (242 sessions), not just the changelog. The changelog
> rarely announces transcript fields: the v2.1.221–v2.1.286 reviews below found "nothing",
> yet the census found these uncaptured fields from that range. Now captured per generation
> (`gen_metadata_turn_signals`) and rolled up to the session `turn_signals` metadata:
> - `requestedModel` (assistant, 2.1.295) — the model asked for. Equal to `message.model`
>   except after a fallback, so it is emitted as `requested_model` + `model_fallback: true`
>   only when the two differ; session tag `model-fallback`.
> - `thinkingDurationMs` (assistant, 2.1.287) — written on every streamed entry of a
>   message with differing values; max per message, summed per turn → `thinking_duration_ms`.
> - `truncatedAfterOutput` (2.1.289) / `isAbortedMidStream` (2.1.252) — turn flags
>   `truncated_after_output` / `aborted_mid_stream`; session tag `has-truncated-output`.
> - `advisorModel` (2.1.280) — echo of the `/advisor` setting on every entry, not proof the
>   advisor ran; emitted as `advisor_model`.
> - `turnOrigin` (user, 2.1.278: `human`/`sdk`/`task_notification`/`peer`) — on the entry
>   that opens a turn; `turn_origin` per generation, `turn_origins` counts per session.
>   Overlaps the older `origin`/`promptSource` used by `prompt_provenance`, but is present
>   on every opening entry rather than a minority.
>
> Second census against **v2.1.300** (2026-10-18, 199 transcripts incl. subagents). Now
> captured:
> - `cost-state` entry — Claude Code's own running cost. Usually cumulative across resumes
>   (same `startTime`, totals only grow), so the last entry is the session total — but 5 of
>   85 local sessions had a `startTime` after their first entry (an earlier process, e.g.
>   CC 2.1.252, whose cost was not restored); those get `partial: true` and no `gap_usd`.
>   Written when the CLI exits: **before** `SessionEnd` fires, never before `Stop` (tested
>   with a throwaway hook on 2.1.300), so live Stop fires lack it and a SessionEnd fire or
>   `--reprocess` fills it in. Rollup `cli_cost_state` + score `cli_cost_usd`. Tokens and
>   cost match the hook to the cent where the transcript records every call (a
>   `bypassPermissions` price-watch run: no classifier calls). Over the 85 sessions that
>   cost-state covers whole, CLI − hook = $65.79, made of exactly four parts:
>   - $35.28 — the Haiku calls behind WebFetch (page summaries) and WebSearch, including
>     the $0.01 search fee. Not in any transcript: `side_model_cost_usd`.
>   - ~$19.9 — auto-mode classifier calls on the session's model, one per classified tool
>     call (mostly cache reads, ~10 output tokens). Cost not in the transcript; the count is
>     (distinct `serverClassifierRequest`): `classifier_requests`.
>   - $6.31 — subagent output under-recorded: since CC 2.1.289 subagent transcripts often
>     keep only a message's stream-start entries (0–21% of subagent messages end on a final
>     entry, 99–100% on the main thread). Detectable, not recoverable:
>     `subagent_costs.partial_messages`, tag `subagent-usage-partial`. The parent's Agent
>     `toolUseResult.usage` carries only the agent's **final** message's usage.
>   - ~$4.26 — Claude Code prices **Sonnet 5.5 cache reads at $0.20/M**; the pricing page
>     says $0.10/M (0.05x, re-verified 2026-10-18). The CLI is wrong here, not the hook.
> - `async_hook_response` attachments — exit code + stderr of every `"async": true` hook.
>   The only place a failing background hook shows up (it caught this hook's Stop command
>   exiting 2 during the 2026-10-11 migration). Rollup `async_hooks`, tag `has-hook-failures`.
> - `quotaLimits` (or `apiErrorParams.rate_limit_info`) and `apiError` on the rate-limit
>   stub — rollup `rate_limits`, tag `rate-limited`, `api_error_messages.by_api_error`.
> - `system/scheduled_task_fire` + `scheduledTaskId` on the prompt it writes — rollup
>   `scheduled_tasks`, per-generation `scheduled_task_id`, tag `scheduled-task`.
> - `continued-in` (`continuedInSessionId`) — rollup `continued_in`, tag `continued`.
>   The successor transcript starts with a copy of the predecessor's history (same
>   `uuid`s and message ids, `sessionId` rewritten), which both sessions billed until
>   2026-10-18 (8 of 11 local pairs, $9.93). The predecessor now keeps the copy; see
>   "Continued sessions" under Important Notes.
> - `relocated` (`relocatedCwd`, e.g. entering a worktree) — rollup `relocations`.
> - `attributionAgent` (subagent transcripts only; equal to the `.meta.json` `agentType`
>   in 96/96) — per-generation `attribution_agent` on subagent generations.
> - `perTurnEffort` — equal to `effort` (12,196 entries) or null (7,131); set alone only
>   on `<synthetic>` stubs, which `build_turns` skips. Used as a fallback for a missing
>   `effort`, never as an override.
>
> Seen but **not captured**: `turnPosition`, `apiBlockIndex`, `requestRef`, `thinkingDisplay`, `input_transformations`, `wireToolInputs` /
> `wireIngestContext` (raw tool inputs, already in tool spans), `usage.fallback_credit`
> (always null so far), `credential_org` (org UUID), `hook_success` attachments (hook
> stdout, PII + size; `system/stop_hook_summary` already covers Stop), and the
> `api-request` / `api-request-blob` / `api-request-shape` entries (raw request params,
> tool schemas and auto-mode classifier context — large, and `api-request-blob` holds
> message bodies).
>
> Changelog **v2.1.323–v2.1.358** reviewed (2026-12-25; added / changed / removed entries, no
> transcript census). What matters here:
> - 2.1.354 made **Opus 5.6 and Sonnet 5.6** the default Opus and Sonnet; see Cost Model. Both start
>   at effort `medium`, and effort saved for the 5.5 models does not carry over.
> - 2.1.335 added an **`Interrupt` hook event** (says whether a person, another session or the system
>   stopped the turn). 2.1.345 added `model` and `context_window.context_window_size` to what Stop
>   hooks receive. Neither is captured yet.
> - Subagent progress summaries on the Anthropic API are now written by the small fast model from
>   short notes instead of the whole conversation, so that unrecorded side-query spend shrinks.
>   `CLAUDE_CODE_DISABLE_AGENT_PROGRESS_SUMMARIES=1` turns them off.
> - Auto-compact's per-model default is near 400K on most 1M models (rolling out), so expect more
>   compactions unless `autoCompactWindow` is set.
>
> Changelog **v2.1.319–v2.1.322** reviewed (2026-11-10). What matters here:
> - 2.1.321 added **Claude Fable 5.2** (`claude-fable-5-2`) as the default Fable model; see
>   Cost Model. Saved Fable 5.1 picks move to `fable`, so new Fable sessions bill at 5.2 rates.
> - 2.1.321: fast mode under rate limits now retries at standard speed on the same model
>   first. Each reply's `speed` is still per message, so the per-turn price follows it.
> - 2.1.319: PostToolUse hooks run (10 s budget) on tool calls that finish after a new
>   message interrupts the turn. Not used by this repo.
> - The changelog names no new transcript-JSONL fields or Stop/SessionEnd input changes (no census this pass).
>
> Changelog **v2.1.301–v2.1.318** reviewed (2026-11-04), plus a small census of the 3
> transcripts (1 main, 2 subagents) a 2.1.318 cloud session wrote. What matters here:
> - **2.1.307 fixed "subagent transcripts recording placeholder token usage and an empty
>   stop reason for streamed responses"** — the cause of `subagent-usage-partial`. In the
>   2.1.318 census every subagent message (6/6) ends on a final entry with full usage.
>   Sessions from before 2.1.307 keep the tag; newer ones should not raise it.
> - A `claude -p` run inside a session now gets its own session ID and transcript
>   (`CLAUDE_CODE_DISABLE_NESTED_SESSION_ID=1` restores the old behaviour); before, it
>   wrote into the enclosing session's transcript.
> - 2.1.312: transcript `effort` now names the level in force, not one picked mid-task
>   that the model had not applied yet.
> - Gateways send dotted model IDs (`claude-opus-4.8`); see `_normalise_model_id()`.
> - Opus 4.8 fast mode deprecated, removed 2026-11-30 (Pricing Multipliers).
>
> Seen in the 2.1.318 census, **not captured yet** (one session is too few to design from):
> `attributionMcpServer` / `attributionMcpTool` on assistant entries (the MCP counterpart
> of `attributionSkill`), `permissionDecision` on tool results (`{decision, source,
> reasonType: classifier|rule, ruleSource}` — how a call was approved, complementing
> `toolDenialKind`), `promptCacheRequested` (`5m`/`1h`), and on Agent tool results
> `resolvedModel`, `toolStats`, `totalTokens`, `totalDurationMs`. New entry types
> `tools-used` (cumulative tool-name list) and `atis-latch` carry no signal.
>
> Changelog v2.1.253–v2.1.286 reviewed for new transcript-JSONL fields or hook-input changes — nothing
> found (changes were fixes to redaction, subagents, retries and model fallback). One behaviour
> to note: since 2.1.286 a refused default model is retried once on the previous model of the
> same tier, so a session can carry turns from two models; per-turn `model` already handles it.
> Changelog v2.1.221–v2.1.252 reviewed for new transcript-JSONL fields — nothing found (changes were
> hook-event additions (`PreModelSwitch`/`PostModelSwitch`), worktree/UI/TUI fixes, not new
> transcript entry types).
> Note: `agent_id`/`parent_agent_id` and skill `invocation_trigger` are OTel-span /
> hook-stdin fields, **not** transcript JSONL — unreachable by this hook's transcript
> parsing.
>
> New in v2.1.220: **`effort` is now a per-assistant-entry transcript field** (previously
> reachable only via the `$CLAUDE_EFFORT` env var, session-level and live-fires-only).
> Captured per-generation as `effort` metadata and rolled up to the session
> `effort_level` / `effort:<level>` tag. It survives `--reprocess`. The `$CLAUDE_EFFORT`
> env fallback was removed 2026-10-11: every transcript still on disk (Claude Code keeps
> 30 days) carries the field.
> Within a turn the **last** non-empty value wins, so a mid-turn `/effort` change is
> attributed to the level the turn finished under.
>
> Also observed in v2.1.211+: the random 3-word `slug` returned as a field on
> `assistant`/`user` entries (see Trace Name precedence — deliberately not used for
> naming), and `file-history-delta` entries alongside `file-history-snapshot`.
> `promptSource` (`typed`/`queued`/`suggestion_accepted`/`sdk`/`system`) and `origin`
> (`{kind: human|task-notification|peer}`) on user entries are captured as
> `prompt_provenance`. Both are present on only a minority of prompt entries — 159 of
> 599 across a 159-transcript census — so untagged ones are classified by shape
> instead (`classify_untagged_prompt`): a `<command-name>` entry is a human prompt
> via `slash_command` (75 of them, the largest untagged group), a sidechain root
> (`isSidechain` with no `parentUuid`) is an `agent-dispatch` — the task prompt the
> parent wrote for a subagent — and `isMeta` / `[Request interrupted by user]` /
> `<local-command-stdout>` entries are counted separately as `meta_entries` and
> `interruptions` rather than as prompts. Text is read only to match those markers,
> never stored.
>
> New in v2.1.169–v2.1.181: assistant-channel API-error/auto-retry stubs
> (`isApiErrorMessage`), user interrupts (`interruptedMessageId`), and the
> `system:informational` subtype (CLI warnings, e.g. "Unknown command"). The
> `isApiErrorMessage` stubs are zero-usage synthetic entries (`model:"<synthetic>"`)
> whose content is error text ("You've hit your session limit", "model not found");
> `build_turns` **skips** them so they cannot overwrite a turn's real output / timing /
> `stop_reason`. The high-frequency `mode` and `last-prompt` entry types are internal
> bookkeeping (current input mode, last-prompt UUID pointer) and deliberately not captured.
>
> New in v2.1.19x: `system/turn_duration` (per-turn wall-clock `durationMs` +
> `messageCount`) — captured as per-turn `duration_ms` when already written at send time
> and rolled up to `active_duration`; `queue-operation` (prompt-queue
> enqueue/dequeue/popAll/remove with prompt `content`) — captured as `queue_operations`
> wait-time analytics (content NOT stored, PII). The `agent-setting` entry
> (`{agentSetting: "claude"}` = the FleetView selected agent persona) is observed but
> **not captured** — always `"claude"` on first-party installs, so no signal yet; revisit
> if non-default agents appear (would become an `agent-setting:<slug>` tag).

Each turn is its own trace, grouped by `session.id` (Langfuse **Sessions** view sums
cost and tokens across them). A turn trace carries:

- **name** — the turn's prompt (80 chars, redacted); fallback `Turn <n>`. A turn with no typed
  prose is named by what started it (`_stub_label`): `/<command> <args>` for a slash command,
  `Task notification: <summary>` for a background task finishing, `Skill: <name>` for a skill
  body. Without this, 147 of 483 local turns were named by raw `<task-notification>` /
  `<local-command-caveat>` markup or the first line of a skill body
- **metadata** — session state as of the fire that sent it: `session_title` (see
  precedence below), `cwd`, `repo_name`, `git_branch`, `cli_version`, `entrypoint`,
  `custom_title`, `ai_title`, `agent_name`, `session_kind`, `permission_mode`,
  `effort_level`, `worktree`, `remote_control`, plus `turn_index`
- **tags** — the session's tags as of that fire (below). An early turn therefore lacks tags
  that only appear later (e.g. `pr:<N>`); the session score's `tags` rollup has them all.

Session-wide rollups are not on the traces: they ride on the session-level
**`session_cost_usd` score** (see Hook-Level Scores), whose `metadata` holds every
"Session Rollups" key below and which every fire overwrites.

**Tags** (filterable in Langfuse UI). A tag earns its place by splitting sessions:
values every session shares, and values unique to one session (names, counts),
stay in metadata. The one exception is `title:` (below), kept so the tag filter
works as a pick-list of sessions by title. Removed 2026-10-26 after a census of 97 local sessions
(131 distinct tags → 67): `claude-code` (every trace), `opus`/`sonnet`/`haiku`
(`model:<id>` says it), `permission:<mode>` (only ever `auto`; `permission_mode`
metadata), `agent-name:<title>` (48 values in 49 sessions; `agent_name` metadata),
`subagents:<n>` (`subagent_costs`), `worktree:<name>` (now `worktree`) and
`has-background-tasks` (live fires only, lost on reprocess; `background_tasks`
metadata). The bare repo and entrypoint tags became `repo:` / `entrypoint:`. Traces
sent before keep their old tags until `--delete-traces` + `--reprocess`.
- `repo:<name>` — derived from `cwd` (e.g., `repo:langfuse-observability`)
- `title:<session_title>` — the session's title, so Aazuree can pick a session from the tag filter by name instead of by session ID. Same source order as `session_title` metadata: custom title → `ai_title` → `agent_name` → first real prompt (redacted) → `repo/branch`. Whitespace collapsed to single spaces, cut to 60 chars + `...`. One value per session by design (added back 2026-10-26, the day `agent-name:` was dropped). Each fire tags only the turns it sends, so a turn sent before Claude Code wrote the `ai-title` keeps the fallback title (census of 108 local sessions: `ai_title` is present by user-turn 1 in 64 of 70, by turn 2 in the other 6)
- `model:<id>` — one per distinct exact model ID in the batch (e.g. `model:claude-opus-5-5`), so Opus 5 and Opus 5.5 sessions can be filtered apart
- `refusal:<category>` — one per distinct `stop_details.category` on refused turns (`cyber`, `bio`, `reasoning_extraction`, ...; null category → `uncategorized`). Opus 5.5 added `bio` and `reasoning_extraction` classifiers
- `entrypoint:<name>` — `cli`, `sdk-cli` or other launch method
- `fast` — present if any turn used `/fast` mode
- `has-errors` — present if API errors occurred during the session (`system/api_error` entries)
- `has-api-error-messages` — present when the session had assistant-channel API-error/auto-retry stubs (`isApiErrorMessage`); see `api_error_messages` metadata
- `has-interrupts` — present when the user interrupted (ESC) at least one assistant turn (`interruptedMessageId`)
- `model-fallback` — present when any turn was answered by a different model than its `requestedModel` (CC 2.1.295+)
- `has-truncated-output` — present when any turn carried `truncatedAfterOutput`
- `has-queued-prompts` — present when a prompt the user typed waited in the queue (≥ `QUEUE_MIN_WAIT_MS`) while the agent was busy; harness messages and instant delivery do not count. See `queue_operations` metadata
- `model-missing` — present when any turn had **billable tokens but no `model` field**; that turn's cost is reported as `$0` (never defaulted to a priced model) and a `[WARN]` is logged. Filter on this to find sessions with under-reported cost from upstream transcript gaps.
- `pr:<N>` — one tag per PR linked from the session (via `pr-link` transcript entries)
- `session-kind:{bg|fg}` — background job vs interactive foreground session. Claude Code writes only `sessionKind: "bg"`, so a `cli` session without it is `fg`; SDK runs (`sdk-cli`) and transcripts with no entrypoint get no kind (they used to default to `fg`)
- `effort:<level>` — effort level for the session (`low`/`medium`/`high`/`xhigh`/`max`). Sourced from the per-turn transcript `effort` field (CC 2.1.220+, last turn that carried one), so it is present on reprocessed sessions too
- `skill:<slug>` — one per distinct `attributionSkill` observed in the session (e.g., `skill:superpowers:brainstorming`)
- `plugin:<name>` — one per distinct `attributionPlugin` observed (e.g., `plugin:superpowers`)
- `compacted` — present when the session was context-compacted (a `compaction` rollup exists)
- `compact-trigger:<trigger>` — one per distinct compaction trigger (`manual`/`auto`; `unknown` omitted)
- `remote-control` — present when the session was bridged to claude.ai (Remote Control / `/remote-control`)
- `permission-bypass` — present when `bypassPermissions` was active at any point in the session
- `worktree` — present when the session ran inside a Claude Code worktree (from the last `worktree-state` entry; its name is in `worktree` metadata)
- `has-subagents` — present when the session dispatched subagents
- `nested-subagents` — present when any ingested subagent was spawned by another subagent (depth ≥ 2; CC 2.1.172+)
- `subagent-usage-partial` — present when a subagent message's transcript entries stop before its final one (CC 2.1.289+); its output tokens, and so the subagent cost, are a lower bound. See `subagent_costs.partial_messages`. Fixed upstream in CC 2.1.307
- `cost-overcount` — the hook bills more tokens of some model than Claude Code's own `cost-state` counted (worth > `OVERCOUNT_TOLERANCE_USD`). Always a hook bug: the CLI also counts calls the transcript never records. See `cost_check`
- `cost-unreconciled` — Claude Code counted more output tokens than the transcript records, beyond what its unrecorded side calls explain: a message the transcript (or the hook) lost. See `cost_check`
- `duplicate-billing` — an API message is billed by more than one of the parent and its subagents. See `cost_check.duplicate_messages`
- `has-hook-failures` — present when an `"async": true` hook exited non-zero (`async_hook_response` attachments); see `async_hooks` metadata
- `rate-limited` — present when a request was refused for quota (`quotaLimits.status: rejected`); see `rate_limits` metadata
- `scheduled-task` — present when a session cron task fired in the session (`system/scheduled_task_fire`, or a prompt carrying `scheduledTaskId`)
- `continued` — present when the session was continued in another one (`continued-in`); see `continued_in` metadata
- `continuation` — present when the session continues another one; see `continued_from` metadata
- `stop-reason:<reason>` — one per distinct **anomalous** terminal `stop_reason` in the session (`max_tokens`, `stop_sequence`, `refusal`, `pause_turn`, or any unknown reason). The high-frequency normal reasons `end_turn` (turn done) and `tool_use` (paused to call a tool) are **not** tagged — they'd flood every trace with no signal (`NORMAL_STOP_REASONS`). Full per-reason counts live in the `stop_reasons` metadata regardless. Filter on `stop-reason:max_tokens` to find turns whose output was truncated at the token cap.

**`session_title` precedence:**
1. `customTitle` from `type: "custom-title"` (user-set via in-CLI title command)
2. `aiTitle` from `type: "ai-title"` (Claude-generated short title once enough session context exists)
3. `agentName` from `type: "agent-name"` (auto-generated mid-session slug, e.g. `langfuse-usagedetails-fix`)
4. Truncated first non-synthetic user prompt (80 chars) — the turn's `display_prompt`: the first typed (non-`isMeta`) text that is not a `<tag>` stub or an interrupt marker, else the stub label (`/command args`, `Skill: <name>`)
5. `{repo_name}/{git_branch}` composite — stable fallback when prompt is empty
6. `"Claude Code Session"` hardcoded fallback

The auto-generated 3-word slug (e.g. `goofy-frolicking-dove`) was removed from
JSONL transcripts in Claude Code v2.1.112 and **returned in ~v2.1.211** — no longer as its
own entry type, but as a `slug` field on `assistant`/`user` entries. It is deliberately
**not** used for trace naming: it is a random handle (`sharded-shimmying-hummingbird`),
whereas `agentName` is descriptive of the actual task (`context window optimization`).
The `agent-name` entry (~30% into a session)
provides a stable, descriptive slug once the model identifies the task. Turns sent early
carry the first prompt as `session_title`; turns sent after `agent-name` appears carry the
slug.

**Session Rollups** (`metadata` of the `session_cost_usd` score):
All rollups below are computed over the **whole session** on every fire, and the score
upserts, so it always shows the latest. Keys whose value would be null are omitted. It
also repeats the session state listed above and the full `tags` list.
- `git_branch`, `cli_version`, `entrypoint`, `repo_name`, `cwd`
- `turn_count`, `tool_calls_total`, `total_tokens`, `total_input_tokens`, `total_output_tokens`
- `session_cost_usd` — cost of every parent (non-subagent) turn in the session; equals `subagent_costs.parent_cost` when subagents exist
- `api_errors` — error summary from `system/api_error` entries: `total_count`, `by_status` (HTTP codes), `first_error_at`, `last_error_at`
- `api_error_messages` — **separate** assistant-channel error/retry summary from `isApiErrorMessage` entries (CC 2.1.179+/2.1.181 auto-retry): `{count, by_status (apiErrorStatus, e.g. 404/429/529), by_error (e.g. model_not_found/rate_limit), first_at, last_at}`, plus `by_api_error` (the specific `apiError`, e.g. `usage_limit_reached` behind `rate_limit`) when any entry carries one and `max_retry_attempt` when any entry carries `retryAttempt`. Null when none. From `extract_api_error_messages()`. Distinct channel from `api_errors`; these stubs are skipped by `build_turns` so they don't pollute turn output.
- `interrupts` — `{count}` of user interrupts (ESC mid-turn) from `interruptedMessageId` on `user` entries. A friction / misalignment signal. Null when none. From `extract_interrupts()`.
- `queue_operations` — prompts the user queued while the assistant was busy, from `type:"queue-operation"` entries: `{operations: {<op>: n}, queued, executed, absorbed, removed, harness_messages, total_wait_ms, max_wait_ms}`. `queued` counts typed prompts that waited at least `QUEUE_MIN_WAIT_MS` (1 s): `executed` left by `dequeue`/`popAll` (started a turn), `absorbed` by `remove` with `reason: absorbed_mid_turn` (joined the running turn), `removed` by any other `remove`. Waits cover executed and absorbed prompts. Not counted: `harness_messages` (`<task-notification>` / `<agent-message>` enqueues Claude Code writes itself: 112 of 255 enqueues, 2026-10-26) and prompts delivered within 1 s (SDK and bg sessions deliver their first prompt through the queue). Until 2026-10-26 both counted, and every `absorbed_mid_turn` (123 of 123 `remove`s) was reported as a user cancel, so 75 of 97 sessions were tagged `has-queued-prompts`; now 25. `remove` takes the pending prompt with the same content, `dequeue` the oldest. Prompt `content` is **not stored** (PII). Null when there are no queue operations. From `extract_queue_operations()`.
- `stop_reasons` — rollup of per-turn terminal `stop_reason` (the API's reason each turn ended): `{by_reason: {<reason>: count}, turns_counted, last}`. `last` = the terminal reason of the session's final turn that carried one (the outcome). Null when no turn carried a stop_reason. Anomalous reasons also surface as `stop-reason:<reason>` tags. When any turn was refused, adds `refusal_categories: {<category>: count}` from the API's `stop_details.category` (null → `uncategorized`), also tagged `refusal:<category>`. From `build_stop_reasons_summary()`.
- `cost_by_model` — per exact model ID: `{turns, input_tokens, output_tokens, cache_read_tokens, cache_create_tokens, cost_usd, by_effort: {<effort|unset>: {turns, cost_usd}}}`. Turns with no model go to `_missing`. From `build_model_cost_breakdown()`.
- `opus_5_5_savings` — Opus 5.5 turns re-priced at Opus 5 rates: `{turns, actual_cost_usd, opus_5_equivalent_cost_usd, saved_usd}`. An estimate: same token counts assumed (same tokenizer, but a different model and default effort would not spend exactly the same). Null without Opus 5.5 turns. From `build_opus_5_5_savings()`.
- `active_duration` — session rollup of per-turn wall-clock from `system/turn_duration` entries: `{total_ms, turns_measured, max_ms}`. `total_ms` is *active* time (Σ per-turn `durationMs`, each turn start→end incl. tool execution) — distinct from the trace wall-clock span, which also counts idle time between turns. Null when no turn carried a duration (CC before ~2.1.19x never emitted the entry). From `build_active_duration_summary()`.
- `custom_title` — user-set session title (when present)
- `permission_mode` — last permission mode observed
- `pr_links` — list of `{number, url, repository, timestamp}` from `pr-link` entries
- `away_summaries` — list of `{content, timestamp}` from `system/away_summary` entries
- `agent_name` — auto-generated session slug from `type: "agent-name"` entry (null when absent)
- `ai_title` — Claude-generated short title from `type: "ai-title"` entry (null when absent)
- `session_kind` — `bg` or `fg` (see the `session-kind` tag); omitted for SDK runs
- `attachments` — `{count, by_type}` summary of `type: "attachment"` entries (hook outputs, file/image attachments). Only counts + types are captured; payloads are not (PII + size). Null when no attachments.
- `local_commands` — list of `{content, timestamp}` from `system/local_command` entries (slash-command stdout, e.g. `/compact` summaries). Wrapper tags stripped, content truncated to 200 chars and run through `redact_secrets`. Capped at 20 entries. Null when none.
- `file_snapshots` — `{snapshot_count, tracked_files_count}` from `file-history-snapshot` entries (null when no snapshots)
- `stop_hook` — `{total_hook_fires, total_duration_ms, max_duration_ms, hook_errors, prevented_continuation_count}` from `system/stop_hook_summary` entries (null when none)
- `skill_attribution` — per-session rollup from `attributionSkill`/`attributionPlugin` on assistant entries: `{skills_used, plugins_used, top_skill, skill_turn_counts, skill_cost_breakdown}`. `skill_cost_breakdown[<skill>]` = `{turns, input_tokens, output_tokens, cache_read_tokens, cache_create_tokens, cost_usd}`. Turns lacking attribution go to a `_unattributed` bucket inside the breakdown and are excluded from `skills_used`/`top_skill`. Null when no attribution data in session.
- `total_iterations` — sum of per-turn `iteration_count` across the session (server-side agentic-loop iterations from `usage.iterations`).
- `cache_miss` — session rollup of cache misses from `message.diagnostics.cache_miss_reason`: `{total_missed_tokens, by_reason: {<type>: count}, turns_with_miss}`. Explains *why* `cache_hit_rate` is low and how many input tokens were re-sent (e.g. `tools_changed`). Null when no turn missed cache.
- `effort_level` — session effort level (`low`/`medium`/`high`/`xhigh`/`max`), last-observed. From the per-turn transcript `effort` field (CC 2.1.220+), so it survives `--reprocess`. See per-generation `effort` for the per-turn value.
- `compaction` — rollup of `system/compact_boundary` events: `{count, triggers: {<trigger>: n}, total_tokens_reclaimed (Σ preTokens−postTokens), total_pre_tokens, total_post_tokens, total_duration_ms, events: [{trigger, pre_tokens, post_tokens, tokens_reclaimed, duration_ms, timestamp}]}`. Surfaces context-window pressure and the token/time cost of compaction. Legacy `type:"summary"` entries (pre-`compactMetadata`) count with `trigger:"legacy"` and no token fields. Unknown triggers pass through verbatim. Omitted when never compacted. From `extract_compaction()`.
- `remote_control` — `{bridge_session_id, url}` from `bridge-session` + `system/bridge_status` entries (the Remote Control / phone-web bridge). Either field may be absent independently; `url` correlates with the claude.ai session. **No timestamps** on these entries. Null when the session was never bridged. From `extract_bridge()`.
- `permission_timeline` — `{modes_used (sorted distinct), sequence (file-order, consecutive dups collapsed), transition_count, ever_bypass, ever_accept_edits}` from `permission-mode` entries. Complements the last-observed `permission_mode` with the full transition history. **No timestamps** on these entries → sequence is order-only, not timed. Null when no `permission-mode` entries. From `extract_permission_timeline()`.
- `worktree` — `{name, branch, original_cwd, original_branch, original_head_commit}` from the last `type: "worktree-state"` entry. Null when the session never entered a worktree. From `extract_worktree_state()`.
- `background_tasks` / `session_crons` — raw lists from the Stop hook stdin payload (v2.1.145+). Live fires only; omitted on reprocess.
- `cli_cost_state` — Claude Code's own totals from the last `cost-state` entry: `{total_cost_usd, hook_cost_usd (parent + subagents, = the session_cost_usd score), gap_usd (total − hook; omitted when partial), side_model_cost_usd (cost of models that answered no message, main or subagent: mostly the WebFetch/WebSearch Haiku), covers_from (process startTime, ISO), partial (startTime > COST_STATE_PARTIAL_S = 120 s after the first entry), stale (a main-thread reply follows the last entry: resumed after that exit, so the total misses the resumed part until the next exit; no `gap_usd`, no cost check. Until 2026-11-10 a live fire on such a session raised a false `cost-overcount`), api_duration_ms, api_duration_without_retries_ms, tool_duration_ms, wall_duration_ms, lines_added, lines_removed, has_unknown_model_cost, by_model: {<model>: {cost_usd, input_tokens, output_tokens, thinking_tokens, cache_read_tokens, cache_create_tokens, web_search_requests}}}`. A positive `gap_usd` is spend the transcript never records (see the v2.1.300 census note for its four parts); a negative one is the hook over-counting. Retry time = `api_duration_ms − api_duration_without_retries_ms`. Absent until the CLI writes the entry on exit. In a continuation (same CLI process: equal cost-state `startTime`) the CLI total carries on from the predecessor's, so `predecessor_cost_usd` (its total as of its `continued-in`) is subtracted for `gap_usd` and the `cli_cost_usd` score, and its per-model cost for `side_model_cost_usd`. From `extract_cost_state()`.
- `cost_check` — the hook's cost checked against Claude Code's: `{status, duplicate_messages, summary}`, plus, when compared, `{overcount_usd, overcount: {<model>: {<kind>: excess tokens}}, output_excess_tokens, output_allowance, side_calls: {classifier_requests, compactions, away_summaries, web_tool_calls}}`. `status`: `ok`, `overcount`, `unreconciled`, `output-lower-bound` (partially recorded subagent messages: no undercount check), or `unchecked: <reason>` (no cost-state yet, partial cost-state, a cost-state followed by replies — the session was resumed after that exit, see `stale` —, continuation, subagent state from before the check). From `build_cost_check()` / `check_cost()`; the thresholds and their fit are under Cost guardrails.
- `async_hooks` — `{count, failures, by_hook: {<hookName>: {count, failures}}, last_failure: {hook, exit_code, stderr, timestamp}}` from `async_hook_response` attachments. `stderr` is redacted, then truncated to 200 chars; only the last failure keeps it. From `extract_async_hook_responses()`.
- `rate_limits` — `{count, by_status, by_type, last: {status, type, resets_at (ISO UTC), overage_status, overage_disabled_reason, is_using_overage, timestamp}}` from `quotaLimits` (fallback `apiErrorParams.rate_limit_info`) on assistant entries. From `extract_rate_limits()`.
- `scheduled_tasks` — `{count, tasks: {<taskId>: {cron, fires, first_at, last_at}}}` from `system/scheduled_task_fire`. The fire's prompt is not stored (it is the opened turn's input). From `extract_scheduled_task_fires()`.
- `continued_in` — id of the session this one was continued in, from `continued-in`. From `extract_continued_in()`.
- `continued_from` — `{session_id, copied_turns, copied_messages}` when this session continues another: the predecessor and how much of this transcript is its copy (turns sent and billed by the predecessor, skipped here). From `resolve_continuation()`.
- `relocations` — `{count, cwds (distinct, first-seen order, max 10), last_cwd}` from `relocated` entries. From `extract_relocations()`.
- `subagent_costs` — see Subagent Cost Tracking. Each agent also carries `models`, `classifier_requests` and `partial_messages` (read from its whole transcript on every full read), and the rollup sums the last as `partial_messages`. `tool_use_id` (its spawning Agent call) and `mode` link it to its Agent span.
- `classifier_requests` — distinct auto-mode classifier calls (`serverClassifierRequest`) across the main and subagent transcripts. Their cost is only in cost-state. From `count_classifier_requests()`.

Extracted from the first `type: "user"` entry in the JSONL transcript via `extract_session_metadata()`.
API errors extracted from `type: "system"` / `subtype: "api_error"` entries via `extract_api_errors()`.
Custom title, AI title, agent name, session kind, attachments, permission mode, PR links,
and away summaries are extracted via `extract_custom_title()`, `extract_ai_title()`,
`extract_agent_name()`, `extract_session_kind()`, `extract_attachments()`,
`extract_permission_mode()`, `extract_pr_links()`, and `extract_away_summaries()` respectively.

**Per-Generation Metadata** (on each generation):
- `speed` — `standard` or `fast` (from `/fast` toggle)
- `service_tier` — API routing tier
- `inference_geo` — inference region (e.g., `us-east-1`)
- `request_ids` — list of Anthropic request IDs for server-side correlation
- `web_search_requests`, `web_fetch_requests` — server-side tool use counts
- `attribution_skill`, `attribution_plugin` — primary skill / plugin for the turn (first non-empty observed)
- `attribution_skills_all` — list of all distinct skills observed in the turn (only emitted when more than one)
- `effort` — effort level for this turn (`low`/`medium`/`high`/`xhigh`/`max`), from the per-assistant-entry transcript field (CC 2.1.220+), falling back to `perTurnEffort` when `effort` is missing. Last non-empty value in the turn wins. Omitted on older transcripts. Pair with `usageDetails` to compare token spend across effort levels.
- `attribution_agent` — subagent generations only: the agent type from `attributionAgent` (`general-purpose`, `web-fetch`, `fork`, ...), first non-empty in the turn.
- `scheduled_task_id` — the session cron task whose fire wrote the turn's prompt (`scheduledTaskId`). Counted per session as `turn_signals.scheduled_turns`.
- `refusal_category` — present only when the turn's terminal `stop_reason` is `refusal`: the `stop_details.category` (or `uncategorized`).
- `iteration_count` — number of server-side iterations in the turn (length of `usage.iterations`; 0 when absent).
- `ttft_ms` — time-to-first-token in ms (first assistant-token timestamp − turn start). Omitted when not derivable.
- `duration_ms` — turn wall-clock in ms from the `system/turn_duration` entry that follows the turn in the transcript (turn start→end, incl. tool execution). CC writes that entry *after* the Stop hook runs, and a turn is sent once, so a live fire usually omits it; a re-ingest has it. Rolled up session-wide as `active_duration`.
- `cost_usd` — the turn's cost (same as `costDetails.total`), for filtering.
- `cache_miss_reason` — dominant cache-miss reason type for the turn (e.g. `tools_changed`), from `message.diagnostics`. Omitted when the turn had no cache miss.
- `cache_missed_tokens` — total input tokens that missed cache in the turn. Omitted when no miss.
- `cache_miss_by_reason` — `{<type>: count}` tally of miss reasons in the turn. Omitted when no miss.

**OpenTelemetry GenAI semantic-convention attributes** (raw span attributes on each generation):
Standard `gen_ai.*` attributes next to the `langfuse.*` ones, so any OTLP backend
(e.g. Laminar, an OTel collector) can read the spans without a custom transform.
- `gen_ai.system = "anthropic"`, `gen_ai.provider.name = "anthropic"`
- `gen_ai.operation.name = "chat"`
- `gen_ai.conversation.id` — session ID
- `gen_ai.request.model`, `gen_ai.response.model`
- `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`
- `gen_ai.response.id` — first Anthropic request ID for the turn (omitted when absent)
- `gen_ai.response.finish_reasons` — `[stop_reason]` (omitted when absent)

Reference: [opentelemetry.io/docs/specs/semconv/gen-ai/](https://opentelemetry.io/docs/specs/semconv/gen-ai/)

**Per-Generation usageDetails** (extended):
- `cache_read` — cache read tokens (shared across tiers)
- `cache_create` — cache creation tokens (split by tier below)
- `cache_5m` — cache creation tokens with 5-minute TTL
- `cache_1h` — cache creation tokens with 1-hour TTL

## Extended Thinking

Extended thinking capture was removed (Claude Code v2.1.112+). As of that version, Claude Code no longer writes thinking text to transcript JSONL files — `thinking` blocks always have an empty `thinking` field. The `has-thinking` tag and `thinking_chars` metadata are no longer emitted.

Visible model reasoning is gated by the API `thinking.display` parameter (default `"omitted"` on Opus 4.7/4.8 and Fable 5, `"summarized"` on older models) — a model-level default applied uniformly across providers. Any difference you observe between Bedrock and first-party/Pro reflects the requesting client's chosen `display` value, not provider-specific gating. Either way it is moot for this hook, which never sees thinking text post-v2.1.112.

## Langfuse API Gotchas

- **Export each span once.** Langfuse v4 does not deduplicate a re-exported span ID on the read path; a re-send creates a second observation and doubles its cost. That is why turns are sent only when finished, why each fire is one request, and why a re-ingest must follow `--delete-traces`.
- **Usage and cost are JSON strings.** `langfuse.observation.usage_details` / `langfuse.observation.cost_details` (a JSON object as a string). Our explicit cost overrides Langfuse's own model-price inference, whose built-in table lags new models by days or weeks — which is why we send explicit costs.
- **Cache tokens only show via usage details.** `cache_read` / `cache_create` (with `cache_5m` / `cache_1h` tier breakdowns) appear as separate line items only because they are keys of `usage_details`.
- **Metadata values are strings.** Each key is its own attribute (`langfuse.trace.metadata.<k>`, `langfuse.observation.metadata.<k>`) so it is filterable; non-string values are JSON-encoded. Any other attribute lands under `metadata.attributes`.
- **Trace-level attributes go on the root span** (the turn's generation): `langfuse.trace.name`, `langfuse.trace.tags`, `langfuse.trace.metadata.*`. `session.id` / `user.id` go on every span so filters work on child observations too.
- **Scores are not spans.** They go to `POST /api/public/scores` and upsert by id. The value is replaced, but **metadata merges key by key** (verified 4.48.0, 4.56.0): a key a later fire no longer writes keeps its old value. Scores belong to no trace, so a trace delete leaves them; `--delete-traces` deletes them by id (`session_score_id`).
- **Ingestion is async.** A 200 means "queued"; observations appear a few seconds later, and malformed-but-parseable attributes are dropped silently.

## Token Anatomy

Most of the cost comes from cache tokens, not input/output. A typical heavy session:

```
input:           471 tokens    $0.01   (0%)
output:       49,515 tokens    $3.71  (10%)
cache_read: 16.1M tokens      $24.21  (63%)   <-- biggest cost driver
cache_create:  545K tokens     $10.22  (27%)
```

The `input + output` count in the Langfuse UI can be misleadingly small. Always check `cache_read` in `usageDetails` for the real volume.

## Subagent Cost Tracking

When Claude Code spawns subagents via the Agent tool, the hook ingests their transcripts as nested observations under the Agent tool span, in the trace of the turn that launched them.

**How it works:**
1. Hook detects `Agent` tool_use events in parent assistant messages
2. Discovers matching subagent transcripts at `<session>/subagents/agent-{id}.jsonl`
3. Correlates via the `.meta.json` sidecar next to each transcript, whose `toolUseId` is the
   spawning `Agent` tool_use id (`build_subagent_meta_index`). Every subagent on disk has one
   (147/147, 2026-10-11). The old agentId-regex and timestamp-proximity fallbacks were
   removed — the timestamp pass also skipped any subagent whose first line has no
   timestamp, which is how Claude Code now starts forked agents (`fork-context-ref`), so
   those were silently dropped before.
4. Ingests each subagent's **finished** turns as generations nested under the Agent tool span
5. Rolls up per-subagent and total harness cost in the session rollup `subagent_costs`

**Background agents and resume:** an async Agent call returns "Async agent launched" at
once, so the parent turn ends while the subagent is still working. Each `sa_state` entry
records the agent's transcript `path`, its `size` at last read, the `parent_span_id` of
its Agent tool span and the `trace_id` of the turn that launched it. Every fire re-reads any
known agent whose file has grown and sends its newly **finished** turns into that trace (an
unfinished last turn waits, same rule as the parent). `ingest_subagent` always reads the
whole subagent transcript (a resumed agent is usually mid-turn, and a tail with no user
prompt builds no turns) and returns the agent's **whole** cost; `_subagent_record` replaces
the stored totals with it rather than adding to them.

**Handback (CC 2.1.289+):** a subagent now ends with a `SubagentHandback` tool call
(its report to the parent) instead of a final `end_turn` reply, so its last turn has
no terminal `stop_reason`. `_handed_back` treats that turn as finished once the
call's `tool_result` is written. Without it the turn waited for `SessionEnd` or a
reprocess, and a background job never fires `SessionEnd` (18 of 131 local subagents,
2026-10-12).

**Nested sub-agents (CC 2.1.172+):** sub-agents can spawn sub-agents up to 5 levels deep.
Transcripts stay in the flat `<session>/subagents/` dir; each `.meta.json`'s `toolUseId`
points at the `Agent` tool_use in the *spawner's* transcript. `ingest_subagent` recurses
(depth cap 5, cycle guard), nesting child generations under the parent agent's tool span.
Each agent appears once in `subagent_costs.agents` with `depth` and `parent_agent_id`.

**Langfuse hierarchy:**
```
Trace (one parent turn; session.id groups the turns)
├── Generation (parent turn)
│   └── Span (Agent tool call)
│       ├── Generation (subagent turn 1)
│       │   └── Span (Read tool)
│       └── Generation (subagent turn 2)
│           └── Span (Agent tool call — nested dispatch)
│               └── Generation (nested subagent turn 1)
│                   └── Span (Bash tool)
```
Session score `session_cost_usd` → metadata `subagent_costs` summary

**Identity metadata** (one meaning per key, at every depth; `tests/test_subagent_identity.py`):
- `subagent_id` — the agent that **owns** the observation: on its generations and its
  tool spans. Absent on the main thread's observations.
- Agent tool spans name the agent they **spawned**: `spawned_agent_id`,
  `spawned_agent_type`, `spawned_agent_description`, `spawned_agent_mode`. Until
  2026-10-26 the main thread's Agent span carried the child as `subagent_id`
  (+ `subagent_type`, `subagent_description`), while a nested Agent span carried its
  spawner there and no child at all.
- Subagent generations: `subagent_id`, `subagent_type`, `subagent_depth`,
  `parent_agent_id` (depth ≥ 2), `spawn_tool_use_id` (the Agent call; = the Agent
  span's `tool_use_id`), `subagent_mode`. Named `Subagent (<type>) Turn N: <prompt>`.
  The duplicate `agent_id` key was dropped.
- `subagent_costs.agents[]` entries carry `tool_use_id` and `mode`, so the rollup
  joins back to the Agent span.
- From `.meta.json`: `requestShape` (`foreground` / `background`) → `mode`;
  `finished: true` marks the agent `complete` (status only — it never releases an
  unfinished last turn, which still waits for its stop_reason or handback). Both are
  absent on older Claude Code (census 2026-10-26: `requestShape` 61/70,
  `finished` 12/70).

**Exclusions:** `aside_question` subagents are skipped (internal sidechain queries).

**Forked subagents (`agentType: fork`):** the transcript starts with a `fork-context-ref`
entry (`parentSessionId`, `parentLastUuid`), then a **copy of the spawner's assistant
message that made the Agent call** — same `message.id`, same usage, new timestamp — and
only then the first user-text entry (the call's `tool_result` plus the fork's directive).
That copy is the spawner's API call, already billed in the spawner's turns, so
`build_turns` leaves it out: assistant entries before the first user text belong to no
turn. Do not fold them into the first turn — that bills the spawning message once more
per fork (census 2026-10-18: 6/6 fork transcripts; three forks of one message would add
3 × its 7,740 output tokens). A per-transcript "sum of messages = sum of turns" check
flags these as missing; it is the session-wide count that must match.
`tests/test_fork_context_copy.py` pins this.

**State:** Subagent offsets stored in `~/.claude/langfuse-state/<session_id>.subagents.json`. Both state files are saved only after a successful send — so a timeout retry re-ingests subagent events rather than skipping them. The parent's own cost is recomputed from the whole transcript each fire (`session_cost_usd` rollup).

**Tags:** Turn traces of a session with subagents get the `has-subagents` tag (the count is `len(subagent_costs.agents)`).

## Important Notes

- **Moved to OTLP, one trace per turn (2026-10-11).** Before, every session was one
  `trace-<session>` trace sent through the legacy ingestion API. Migrate a stack with
  `--delete-traces` **while the stack still runs `legacy`** (deletes every per-turn trace,
  the old `trace-<session>` one and the session scores for each local transcript, and
  resets hook state), wait until the traces are gone, run the one-time `dual` + historic
  backfill so sessions older than Claude Code's 30-day transcript retention stay visible
  (they cannot be re-sent), switch the stack to `LANGFUSE_MIGRATION_V4_WRITE_MODE=events_only`
  (the compose default), then `--reprocess`. Exact steps: REMOTE-DEPLOY.md, "Langfuse v4". `--reprocess` keeps hook state and sends only turns it marks unsent, so it is
  safe to repeat; a full re-send needs `--delete-traces` first, which resets that state.
  (It used to reset state itself, and v4 keeps every export, so a reprocess without a
  completed delete doubled cost.)

- **Continued sessions are billed once (2026-10-18).** When Claude Code continues a
  session in a new one, it writes `continued-in` into the old transcript and starts the
  new one with a copy of the old history (same entry `uuid`s and message ids). The
  continuation can happen mid-turn, before the old session ever fired a Stop. The
  predecessor keeps the copy:
  - **Discovery** (`resolve_continuation`): on its first fire with new lines, a session
    scans the last 64 KB of every other transcript in its project dir for a
    `continued-in` naming it (~2 ms for 61 transcripts), then caches the answer in
    `<session>.continuation.json`. `continued-in` is written before the new session's
    own first entry, so the first fire sees it and "none" is safe to cache.
  - **Flush** (`flush_predecessor`): while the predecessor's state is behind its
    transcript, the successor first runs `process_session` on it with `final` (it is
    over), so the copied part is sent once, under the predecessor.
  - **Skip**: `build_turns(..., copied_message_ids)` leaves copied messages' usage and
    tool calls out and marks all-copied turns `copied`; those are not sent, and turn
    indices (trace ids, `prev_turn_count`) are unchanged. The turn that straddles the
    cut is sent with only the successor's own messages — the predecessor sent its
    half as its last turn. Rollups, scores and every `extract_*` read only the
    successor's own entries (`own_entries`, without the copied `uuid`s).
  - `--reprocess` works in either order: the successor flushes the predecessor if it
    comes first, and skips the copy if the predecessor already sent it.
  - Sessions continued before this fix: their session scores correct themselves on the
    next fire or `--reprocess` (they upsert), but the copied turn traces already sent
    stay until `--delete-traces` + `--reprocess`. A successor whose predecessor
    transcript is gone (30-day retention) cannot be matched and keeps the copy.
- **ClickHouse system logs are capped** by `clickhouse/config.d/z_system_logs.xml`: the noisy `system.*` log tables are disabled, `query_log` / `part_log` keep 30 days, the server log is at `warning`. Left alone they grow without limit and dwarf the Langfuse data. The config only shapes newly created tables; an existing stack drops the old ones once (REMOTE-DEPLOY.md, "ClickHouse system logs")
- `.env` contains generated secrets - never commit it
- The hook never blocks Claude Code: `setup.sh` registers it on Stop / StopFailure / SessionEnd with `"async": true`, and every error, including an unexpected crash, goes to the hook log. A hook registered without `async` runs in the foreground (measured: median 0.8s, max 23s per Stop)
- First Langfuse login may need incognito window (stale CSRF tokens)
- `setup.sh` backs up existing `~/.claude/settings.json` before modifying hooks
- All ports are localhost-only by default. LAN exposure of the dashboard is opt-in via `LANGFUSE_WEB_BIND` in `.env` (bind to host LAN IP; HTTP only, no TLS) — see `REMOTE-DEPLOY.md`. All other services stay `127.0.0.1`.

## Hook-Level Scores

Scores attach to the **session** (`sessionId`, not a turn trace) and are recomputed over the whole session on every fire:

| Score | Type | Values | Source |
|-------|------|--------|--------|
| `session_cost_usd` | Numeric | USD | parent + subagent cost; `metadata` = every session rollup |
| `cache_hit_rate` | Numeric | 0.0-1.0 | cache_read / (cache_read + cache_creation) |
| `tool_error_rate` | Numeric | 0.0-1.0 | executed calls with `[ERROR]` output / executed calls |
| `tool_denial_rate` | Numeric | 0.0-1.0 | denied calls / all attempted calls |
| `cost_residual_usd` | Numeric | USD | `cli_cost_state.gap_usd − side_model_cost_usd`: spend on the session's own models the transcript never records (classifier calls, compaction, partially recorded subagents); negative = the hook bills more than the CLI. Omitted without a whole-session cost-state |
| `cli_cost_usd` | Numeric | USD | Claude Code's own total from the last `cost-state` entry (minus the predecessor's in a continuation); omitted until the CLI writes it on exit. Compare with `session_cost_usd` (`cli_cost_state.gap_usd`) |

All are deterministic (no LLM calls). Score IDs are `uuid5(session:score:<name>)`, so
each fire overwrites the previous value. The three rates are omitted entirely when their denominator is zero
(no cache activity / no executed calls / no attempted calls), keeping "absent"
distinct from a genuine 0.0.

### Classifier Details

**`cache_hit_rate`** — Measures cache warmth. `cache_read / (cache_read + cache_creation)`.
0.0 = cache-miss session (only writes), 1.0 = fully warm. Omitted when there is
no cache activity at all (filter by `cache_hit_rate IS NULL` to find cold sessions).

**`tool_error_rate`** — Fraction of *executed* tool calls whose result was an
error (`[ERROR]` prefix, applied in `extract_tool_results`). High values flag
flaky sessions where tools repeatedly failed. Omitted when the session executed
no tool calls.

Denied calls are excluded from both numerator and denominator. Claude Code marks
a refused call `is_error: true` exactly like a failed one, so without the
`toolDenialKind` split a permission event reads as a broken command — in a
census of 180 local sessions this inflated the score in 19 of them, one from a
true 8.3% to 21.4%.

**`tool_denial_rate`** — Fraction of *attempted* tool calls that were refused,
so the denominator includes the denied ones. `extract_tool_denials` puts the
breakdown in trace metadata as `tool_denials: {denial_count, by_kind}`. The
kinds separate a judgement about the work from a property of the harness:
`user-rejected` (the human declined), `automode-blocked` (the auto-mode
classifier refused) and `automode-unavailable` (the classifier timed out).
Omitted when the session attempted no tool calls.
