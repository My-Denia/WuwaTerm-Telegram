# Core contract: channel auto-translation, `/tr`, and `/review`

The adapter is a client of the WuwaTerm Core `/v1` HTTP API and installs no Core
package (the test suite pins one to serve the API). It requires a Core API URL
and uses `/v1/capabilities` to negotiate optional features. Core owns both
databases.

## What the adapter uses

- `POST /v1/semantic-reviews` returns the semantic issues. The adapter creates one
  run-scoped `OperationExecutionBudget(max_total_calls=len(ready))` (`limits.py`)
  in `review_flow.py`, cancels it on authorization abort or task cancellation,
  and maps `operation_budget` to `llm_budget_exhausted` and `cancelled` to
  `ReviewAborted`.
- `semantic-review-v1` is advertised by Core when enabled. Semantic review is experimental and **off by
  default** (`WUWATERM_SEMANTIC_REVIEW_ENABLED`). With the flag off, or no model
  configured, `/review` runs the dictionary track only and says semantic issues
  are not enabled; no model is called and the `/tr` review button is not shown.
- Pairing is local (`review_backend.plan_pairs`): paragraphs are grouped up to
  1,800 characters a side, with statuses `ready`, `needs_manual_split`,
  `untranslated` and `unpaired_target`. A paragraph over the limit is paired line
  by line when both sides have the same number of lines and each line fits.
  Otherwise it is left for the user to split, as are long texts whose paragraph
  counts differ; nothing is cut inside a line.
- `POST /v1/reviews` with `review_version="review-v2"` runs the dictionary track.
  `direction` is the language of the translation. The term findings come from
  Core's CJK matcher (`wuwaterm-cjk-matcher-v9` through Core 0.12.0,
  `wuwaterm-cjk-matcher-v10` on 0.13.0, `wuwaterm-cjk-matcher-v11` on 0.14.0
  through 0.21.0, `wuwaterm-cjk-matcher-v15` from 0.22.0, and
  `wuwaterm-cjk-matcher-v20` on Core `1.0.18+`; v12-v15 combined layout
  pairing, speaker-label filtering, middle-dot spellings and lowercase leading
  "the"; v16 withdraws a two- or three-character name that only cuts a longer
  unrecorded name via `name_boundary`; v17 keeps complete playable-character
  names in player shorthand; v18 stops singular/plural inflection on proper-name
  categories; v19 judges single-character names by Simplified-folded context;
  v20 treats Chinese words written in lowercase in official English sentences
  as ordinary words in `review-v2`), so single-character CJK names are admitted
  only at plausible right boundaries and translation reference admission and
  `review-v2` share the same matcher helper. v11 adds the opt-in
  `ambiguous-mention-v1` `review-v2` feature on top: a one-character resonator
  name the matcher could not settle but whose surrounding source gives enough
  evidence comes back as a `not_evaluated` finding. Core `0.33.0` `review-v2`
  also recognizes native `zh-Hant` surfaces on both source and target sides
  with canonical `(zh, en)` candidates, keeping the existing longest-match,
  multi-sense and ordinary-word exclusions (a Traditional spelling shared by
  multiple senses credits neither sense; `review-v1` and English-target
  matching are unchanged). A dictionary carrying native `zh-Hant` rows reports
  a matcher revision composed from the base matcher and its Hant attribution;
  a Hant-free dictionary on Core `1.0.18+` keeps `wuwaterm-cjk-matcher-v20`.
  The adapter requests `reason-v1` to explain unevaluated terms. It leaves
  `ambiguous-mention-v1` off.
- Short plain requests use `POST /v1/translations`. Long or formatted input uses
  `POST /v1/documents/translations` (Core 0.39.0, `document-translation-v1`).
  Core receives the full source, structure offsets and hints. The bot restores
  local tags and links from indexed parts and validates the result.
  Core defaults to disabled thinking in both directions
  (`G4`, unchanged in `0.33.0`), so `auto` is opt-in only. Core `0.32.0`
  fixed the G4 translation policy: official `en->zh` terms are always soft
  references and the deterministic post-verify repair always judges the
  request's own term evidence; the `WUWATERM_TRANSLATION_EN_ZH_SOFT_ALL=off`
  and `WUWATERM_TRANSLATION_POST_VERIFY_REPAIR=off` rollback switches and the
  retired `en_zh_soft_all` / `post_verify_repair` constructor arguments are
  removed. Under Core's ADR 0029 revision (`2026-12-25`, aligned on Core
  `1.0.18+`), term-driven automatic corrective retries and the evidence ledger
  whose obligations they read are retired (gender switches and added
  placeholders no longer trigger a retry either). Automatic correction keeps
  one corrective call for missing paragraphs, a lost ordinary placeholder,
  broken tags or markup without words, the lock placeholder retry, and
  rejection of an answer whose paired tags remain broken.
- Long interactive translations (`bot.py`, `_LongTextProgress`): when a `/tr`
  input segments into two or more pieces, one placeholder is sent on the
  first segment and edited at most once every 1.5 s, then deleted when the
  answer arrives (edited to an interrupted/completed note if deletion fails).
  The total comes from the Core stream’s `start` event, and
  every Telegram call is best-effort: a flood wait, a failed edit or a
  revoked authorization drops only that update, logged by `error_type`, and
  never touches the translation.
- Translation and review term references (Core `0.33.0`): Core applies
  official references per occurrence from local sentence and clause context,
  rejects a corrective retry that overwrites a preserved out-of-domain name or
  adds an official translation for it, and keeps mixed-context review
  conservative when sentence alignment is unavailable. Prompts prioritize the
  source, apply a reference only to the matching occurrence (declining
  inapplicable ones), preserve known and user-specified names and explicit
  aliases, and may translate unknown names naturally or keep them. The remote service supplies these rules. For uncertain Latin-script names, Core offers the official translation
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
- `/kb` uses `/v1/knowledge/inspect` when advertised. When `/kb <term>` replies
  to a message, a bounded excerpt (up to 400 characters around the term or
  from the start) is passed as `context_excerpt` to zero-LLM `inspect` only;
  it is never persisted or sent to translation models. When `inspect` returns
  normally with no exact official match and no knowledge evidence
  (`unrecorded_model`), the adapter issues one bounded candidate lookup
  (`/v1/terms/localized?match=candidates` for `ja`/`ko`, `/v1/terms` for
  `zh`/`en`) and shows up to 3 items clearly labeled `可能是 Candidates`
  without marking them as official confirmation; exact or evidence-bearing
  `inspect` hits make zero extra requests. If the knowledge database is
  unavailable and there is no exact hit, `/v1/terms` and `/v1/terms/localized`
  still supply prefix and fuzzy candidates. Queries exceeding the term endpoint
  limit can use `/v1/knowledge/query`.
  A failed lookup is never reported as a missing term. The inspect parser
  rejects a wrong field type as `invalid_response` instead of coercing it,
  and the DTO keeps only the fields the reply renders (official surfaces,
  dossiers, senses, phrases, relations, examples, availability flags and
  provenance). Ranked dictionary candidates come from the fallback reply
  (`lookup_localized_terms` / `lookup_terms` match kinds and reasons), not from
  the inspect answer. The reply distinguishes official-confirmed,
  retrieval-candidate and unrecorded-model provenance and is assembled under
  a UTF-16 budget.
- HTTP upstream errors (`core_backend.py`): `_extract_error_code` propagates a
  response code only when it is one of Core's published
  `TRANSLATION_ERROR_CODES` or a fixed standard HTTP/service code
  (`not_found`, `method_not_allowed`, `conflict`, `upstream_rate_limited`,
  `dictionary_unavailable`, `service_unavailable`, `timeout`). Any other
  upstream string is dropped in favour of the status-derived code, so an
  arbitrary server value is never echoed to the user or logged.
- Linked-channel posts reserve one call for short plain input. Each document
  stream reserves `ceil(source length / 1800) + 1` calls. A terminal frame
  settles actual model usage. A lost stream consumes the reservation.
  Productive limits start another reservation. Transient failures use the
  recovery queue. Both paths replay checked segments in source order, with
  direction, targets and references. Progress lives only in memory.
  Telegram delivery requires a complete document and a current post version.
  HTML replies (>4,096 UTF-16 units) split into balanced HTML chunks rather
  than stripping all markup, falling back to plain text only when tag
  validation or Telegram delivery fails. Before delivery the bot blocks an empty
  result and a leaked internal placeholder and logs an extreme truncation
  (`channel_checks.py`). Capacity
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
- The bot strips wrapper markers from plain text itself
  (`prose.strip_telegram_wrapper_noise`). It removes screenshot markers and
  leaves every other character as written, including full-width spelling,
  punctuation and unrelated blank lines; a marker spelled in full-width letters
  stays. Channel language thresholds and local direction decisions use a
  normalized copy. Short plain HTTP requests leave automatic direction to Core.
  Dictionary queries trim surrounding whitespace on a separate copy.
  HTML payloads stay untouched so placeholders remain aligned. Line-leading
  comparators (`>50% Energy Regen`) and non-marker hashtags (`#spoilersafe ...`,
  `#剧透警告 今汐`) are preserved.
- Automatic direction: Core reads the direction of a request without `--to` from
  the normalized text. Linked-channel posts apply the same rule locally
  (`prose.source_to_chinese`): text containing CJK characters goes to Chinese
  only when its Latin letters outnumber them more than four to one. CJK here
  means Han ideographs and Hangul.

Telegram `0.5.0` aligns `/tr`, `channel.py`, and `/review` with Core `0.12.0`'s
`OperationExecutionBudget`, cancellation boundaries, and failure taxonomy while
preserving Telegram's shared-pointer delivery, resend, and pre-send-only retry
behavior (`0.4.1`).

Telegram `0.6.0` moves the pin to Core `0.13.0`: the adapter owns the wrapper
cleanup and the marker patterns are the narrower 0.13.0 ones (above), and
automatic direction follows Core's new rule. No environment variable the bot
reads changed.

Telegram `0.17.0` moves the pin to Core `0.33.0`. `/tr` replies carry only the
translation, and a dictionary miss offers a bounded `/kb` button on the same
30-minute in-memory record as `/review`; `/kb` serves official surfaces,
ranked candidates and related domain knowledge; `/status` groups its
diagnostics under runtime, channel delivery, and queue and storage while
keeping every existing field. Long interactive translations show throttled
segment progress, and HTTP error codes are allowlisted before propagation.
(Historically, Telegram `0.17.0` declared `wuwaterm>=0.32.2,<1.0` when the
Core package was still embedded; Telegram `0.18.0+` drops that package
dependency and uses the `/v1` HTTP API only.)

Telegram `0.18.0` uses HTTP for every bot request and retains the same
Python compatibility range and Core 0.33.0 pin. Formatted responses carry
the dictionary miss flag through to the lookup button. Interactive commands
request dictionary fallback when advertised and distinguish exhausted quota
from general service failures. See the [upgrade notes](../CHANGELOG.md).

Telegram `0.20.7+` aligns with Core `1.0.18+` over the `/v1` HTTP API
(`wuwaterm-cjk-matcher-v20` on Hant-free dictionaries; ADR 0029 term-driven
corrective retry retired). Long and formatted channel posts still require
Core `0.39.0` or later with `document-translation-v1`; short plain requests
remain compatible with Core `0.32.2` or later.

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
