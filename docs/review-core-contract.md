# Core contract: channel auto-translation, `/tr`, and `/review`

This adapter targets the WuwaTerm Core range declared in `pyproject.toml` (minimum `>=0.32.2,<1.0`; pinned to Core `0.32.5`, commit `bfb32a75`, ADR 0018, 0019, and 0022, `docs/segmentation-v1.md`, `contracts/semantic-review-v1/`). Runtime startup checks the semantic version range plus runtime capability probing (`core_compat.py`) instead of rejecting newer compatible `0.x` Core releases; local mode also accepts the terms database schema Core `0.32.5` writes (`3`) and the legacy schema `2` it still serves for Chinese/English lookups. Service-consumption mode (`core_backend.py`, `HttpCoreBackend`) negotiates optional capabilities via `GET /v1/capabilities` without modifying `GET /v1/meta`'s exact-key contract.

## What the adapter uses

- `semantic_review_async(service, translator, SemanticReviewJob, *, request_id,
  before_llm_call, offload, execution_budget)` returns a
  `SemanticReviewOutcome` whose `body` is the published response and whose
  `error_code` is one of the translation error codes. The adapter creates one
  run-scoped `OperationExecutionBudget(max_total_calls=len(ready),
  max_corrective_calls=0, max_corrective_calls_per_segment=0)` in
  `review_flow.py`, cancels it on authorization abort or task cancellation,
  and maps `operation_budget` to `llm_budget_exhausted` and `cancelled` to
  `ReviewAborted`.
- `semantic_review_enabled()`: semantic review is experimental and **off by
  default** (`WUWATERM_SEMANTIC_REVIEW_ENABLED`). With the flag off, or no model
  configured, `/review` runs the dictionary track only and says semantic issues
  are not enabled; no model is called and the `/tr` review button is not shown.
- `wuwaterm.segmentation`: `SEGMENT_LIMIT` and `pair_segments(source, target,
  limit)`; statuses `ready`, `needs_manual_split`, `untranslated`,
  `unpaired_target`. A ready pair is re-checked against its limit before any
  request.
- `review_pair(..., review_version="review-v2")` for the dictionary track;
  `direction` is the language of the translation. The term findings come from
  Core's CJK matcher (`wuwaterm-cjk-matcher-v9` through Core 0.12.0,
  `wuwaterm-cjk-matcher-v10` on 0.13.0, `wuwaterm-cjk-matcher-v11` on 0.14.0
  through 0.21.0, `wuwaterm-cjk-matcher-v15` from 0.22.0; v12-v15 took no
  matcher input over from v11, so every matcher function, the lexicon slice
  and the single-character name sets are still v11's, while `review-v2`
  admission changed: pairing paragraphs across blank-line-only layout
  differences (v12), generic speaker labels no longer asserted and their
  system/interface subset no longer offered as translation references (v13),
  middle-dot spellings and a lowercase leading "the" on the target (v14),
  combined as v15), so single-character CJK names are admitted only at
  plausible right boundaries and translation reference admission and
  `review-v2` share the same matcher helper. v11 adds the opt-in
  `ambiguous-mention-v1` `review-v2` feature on top: a one-character resonator
  name the matcher could not settle but whose surrounding source gives enough
  evidence comes back as a `not_evaluated` finding. Core `0.32.5` `review-v2`
  also recognizes native `zh-Hant` surfaces on both source and target sides
  with canonical `(zh, en)` candidates, keeping the existing longest-match,
  multi-sense and ordinary-word exclusions (a Traditional spelling shared by
  multiple senses credits neither sense; `review-v1` and English-target
  matching are unchanged). A dictionary carrying native `zh-Hant` rows reports
  a matcher revision composed from the base matcher and its Hant attribution;
  a Hant-free dictionary keeps `wuwaterm-cjk-matcher-v15`. The adapter asks
  for no review feature, so its `/review` report uses the base report without
  the opt-in `ambiguous-mention-v1` findings.
- `/tr` & rich HTML: `translate_request_async` activates Core's single-segment
  `OperationExecutionBudget` (at most 2 upstream calls and 1 shared corrective
  slot across HTML-to-plain fallback, timeout fallback, and paragraph repair),
  so opt-in `WUWATERM_TRANSLATION_THINKING_EN_ZH=auto` cannot trigger a 3-call
  blowup; from Core `0.24.0` both directions default to thinking `disabled`
  (`G4`, unchanged in `0.32.5`), so `auto` is opt-in only. Core `0.32.0`
  fixed the G4 translation policy: official `en->zh` terms are always soft
  references and the deterministic post-verify repair always judges the
  request's own term evidence; the `WUWATERM_TRANSLATION_EN_ZH_SOFT_ALL=off`
  and `WUWATERM_TRANSLATION_POST_VERIFY_REPAIR=off` rollback switches and the
  retired `en_zh_soft_all` / `post_verify_repair` constructor arguments are
  removed.
- Translation and review term references (Core `0.32.5`): Core applies
  official references per occurrence from local sentence and clause context,
  rejects a corrective retry that overwrites a preserved out-of-domain name or
  adds an official translation for it, and keeps mixed-context review
  conservative when sentence alignment is unavailable. Prompts prioritize the
  source, apply a reference only to the matching occurrence (declining
  inapplicable ones), preserve known and user-specified names and explicit
  aliases, and may translate unknown names naturally or keep them. Pure HTTP
  mode receives this behavior from the remote Core service; the embedded
  fallback receives it from the pinned Core runtime and Linux `0.4.4` native
  wheel. For uncertain Latin-script names, Core offers the official translation
  as an optional hint for that occurrence and rejects term retries that
  overwrite a preserved name there. Ambiguous knowledge-base references require
  local context in translation prompts. Core `0.32.3`–`0.32.5` further reject
  single `zh->en` tag-only retries that also rewrite the English prose
  (`My-Denia/WuwaTerm#652`), keep embedded generic plurals inside modified
  English phrases as optional guidance during `en->zh` checks while continuing
  to check standalone official terms (`My-Denia/WuwaTerm#657`), preserve the
  decimal point in leading-dot fractions such as `.5` during native `0.4.4`
  structure checks (`My-Denia/WuwaTerm#658`), and reclaim unused optional gloss
  budget in prose-translation knowledge retrieval for additional validated,
  unambiguous standalone official names while retaining as much original gloss
  context as fits (`My-Denia/WuwaTerm#660`).
- Linked-channel posts (`channel.py`): `channel_post_handler` aligns an outer
  `OperationExecutionBudget` with `ChannelRuntime.reserve(...)` (`allow_plain_fallback`
  gated on `len(plain) <= LLM_INPUT_CHAR_LIMIT` for short posts, and at most one
  shared HTML-to-plain fallback slot for long rich HTML posts when per-minute
  budget allows, while keeping per-segment corrective retries at 0). Long posts
  (>2,000 chars) use paragraph-aware balanced HTML segmentation (preserving
  inter-segment blank lines verbatim) when markup is present, or Core's
  `segmentation-v1` + `TranslationContext(before=ContextBefore(...))` for plain
  text. From Core `0.17.0` on, local Core `translate_protected_async` accepts
  `context`, so cross-segment context runs on protected HTML as well as on
  plain segmentation; an HTTP Core supplies the same input only when it
  advertises both `protected-translation-v1` and `translation-context-v1`. Long
  HTML replies (>4,096 UTF-16 units) split into balanced HTML chunks rather
  than stripping all markup, falling back to plain text only when tag
  validation or Telegram delivery fails. Before delivery, zero-cost
  `wuwaterm.structural_checks.check_segment_structure` (`structure-check-v1`)
  verifies numbers, paragraphs, placeholders, and non-empty output. Capacity
  rejections and transient LLM failures enqueue into a bounded recoverable
  `ChannelTaskQueue` (`channel_queue.py`) with exponential backoff, update-id
  version ordering, and edit superseding. When Core rejects a structurally
  invalid draft with no corrective call left, the queue retains the
  `operation_budget` reason. Each replay uses the normal call limits and
  counts toward the existing attempt cap. A rejected draft is never sent.
- Telegram HTML compatibility (`telegram_html.py`): supports PTB 22.8 / Bot API
  10.0 rich entities including `blockquote`/`expandable`, `<tg-emoji>`,
  `<tg-time unix="..." format="...">` (validated Bot API 10.0 format tokens),
  and normalizes PTB 22.8's `<pre><code class="{language}">` to Telegram Bot
  API's `<pre><code class="language-{language}">` on input and delivery.
- Both embedded and HTTP translation use the local Core 0.32.5 helper
  `strip_telegram_wrapper_noise(value, preserve_source=True)` on plain text.
  It removes screenshot markers and tidies whitespace at the removal sites,
  preserving full-width spelling, punctuation and unrelated blank lines.
  Channel language thresholds and local direction decisions use a normalized
  copy. Short plain HTTP requests leave automatic direction to Core.
  Dictionary queries trim surrounding whitespace on a separate copy.
  HTML payloads stay untouched so placeholders remain aligned. Line-leading
  comparators (`>50% Energy Regen`) and non-marker hashtags (`#spoilersafe ...`,
  `#剧透警告 今汐`) are preserved.
- Automatic direction (Core 0.13.0): with no `--to`, Core reads the direction
  from the normalized user text, and text containing CJK characters goes to
  Chinese only when its Latin letters outnumber the CJK characters more than
  four to one (`0.12.0` translated to English whenever any CJK character was
  present). Wrapper markers left in the text count as Latin letters, so the
  adapter strips them from the text Core reads (including a formatted
  message's plain text), and linked-channel posts take their direction from
  Core's shared resolver through `core_compat.source_to_chinese` (which wraps
  Core's `_resolve_to_chinese`) instead of forcing a direction here.

Telegram `0.5.0` aligns `/tr`, `channel.py`, and `/review` with Core `0.12.0`'s
`OperationExecutionBudget`, cancellation boundaries, and failure taxonomy while
preserving Telegram's shared-pointer delivery, resend, and pre-send-only retry
behavior (`0.4.1`).

Telegram `0.6.0` moves the pin to Core `0.13.0`: the adapter owns the wrapper
cleanup and the marker patterns are the narrower 0.13.0 ones (above), and
automatic direction follows Core's new rule. No environment variable the bot
reads changed.

## Not done

- `before_llm_call` is not passed on `/review`: per-segment concurrency/slot
  accounting runs inside Core, while `review_flow.py` passes the run-scoped
  `execution_budget` and re-checks authorization between segments and before
  delivery.
- No precedents are sent (there is no manuscript in Telegram).
- A real model was never called from this repository's tests; the engine runs
  against a mock HTTP model.

## Limits and costs

- Over 2,000 characters a side, a public member is refused; owner and group
  admins may send up to 12 segments (21,600 characters) per command.
- A command that starts a run spends one slot of the chat's rate limit however
  many segments it has. Requests go one at a time; a rate limit or an exhausted
  budget stops the run with "已完成 x/y 段", and the same content may be
  submitted again.
- A segment answer that does not meet the contract (a span whose text is not
  the submitted slice, an unknown category or `term_effect`, a suggestion that
  is also withheld) is discarded and counted as not reviewed.
- Accepting a suggestion re-checks that the translation still holds the span's
  full text and that accepted ranges do not overlap.
