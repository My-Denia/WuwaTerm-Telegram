<img src="assets/icon.svg" width="64" height="64" alt="">

# WuwaTerm Telegram

[What changed and how to upgrade](CHANGELOG.md)

A standalone Telegram adapter for WuwaTerm's Chinese–English game terminology, centered on **linked-channel auto-translation (P0)** while fully preserving **group/private translation, terminology lookup, and `/review` (P1)**.

- **Core HTTP API**: The bot uses one Core service for translation, review and knowledge lookup. The pinned Python package supplies text processing, segmentation and execution budgets.

## Channel auto-translation (P0)

When the bot is authorized in a linked discussion group (`WUWATERM_CHANNEL_AUTOTRANSLATE=1`), it automatically translates channel posts in-thread and syncs edits in place:

- **Long and formatted posts** require Core 0.39.0 or later with `document-translation-v1`. Upgrade the Core service first. Short plain text still works on earlier servers. Unsupported posts enter the bounded queue and appear in `/status`.
- **Document privacy and delivery**. The bot sends the whole visible source and any completed translations to Core. Formatting tags and link destinations stay local. Core supplies context, validates each segment and can retry damaged formatting as plain text. Only a complete translation is delivered. Telegram replies over 4,096 UTF-16 units are split into balanced chunks. A restart discards in-memory translation progress and follows the existing queue recovery policy.
- **PTB 22.8 / Bot API 10.0 rich message compatibility**: Supports `blockquote` and `blockquote expandable`, `<tg-emoji emoji-id="...">`, `<tg-time unix="..." format="...">` (with attribute validation), and fenced code blocks rendered as `<pre><code class="{language}">` as well as `language-xxx`.
- **Zero-cost deterministic output checks**: Before publishing or editing a channel reply, the adapter runs Core's deterministic `check_segment_structure` (`structure-check-v1`) plus leaked-placeholder and severe-truncation checks with zero model cost. Critical defects (empty output or leaked internal placeholders) block delivery and trigger safe retry; structural warnings record sanitized counters without leaking post text.
- **Bounded, recoverable retry queue & five-stage delivery state**: Capacity rejections (`queue_full`, `llm_budget`), Core's request limit (429 `rate_limited`) and transient LLM/gateway failures enqueue the post into a bounded `ChannelTaskQueue` with a single five-stage delivery state machine (`pending` → `translating` → `delivering` → `completed` | `delivery_unknown`, with `failed` / `expired` as terminal task states) instead of silently dropping it. A retry waits at least as long as the `Retry-After` Core sent with a 429, within the queue's usual attempt and expiry limits. Each channel post shares one `OperationExecutionBudget` (bounded by the earliest of queue expiry, post freshness, and `min(core timeout × planned calls, WUWATERM_CHANNEL_OPERATION_MAX_SECONDS)` — default cap 900s), newer edits with different content can abort an in-flight translation before delivery starts, and every Telegram send/edit/delete/HTML-fallback/dictionary-hit call passes through a unified pre-send hook that verifies lease, version, operation phase, and write-ahead `delivering` persistence before calling the Bot API. Timeouts, network errors, or cancellation/crashes during `delivering` record a body-free `delivery_unknown` tombstone (retained until post expiry under a separate `WUWATERM_CHANNEL_QUEUE_UNKNOWN_MAX_SIZE` cap, default 256, never evicting valid records and blocking new work when full) and are never auto-resent; explicit 429 `RetryAfter` returns to `pending` (or `resume_partial` when earlier chunks are confirmed) unless a prior chunk is already unknown. On shutdown, new claims stop, `translating` tasks cancel immediately, and `delivering` tasks wait up to `WUWATERM_CHANNEL_SHUTDOWN_DELIVERY_GRACE_SECONDS` (default 5s, strictly shorter than Docker's 10s stop grace) before persisting `delivery_unknown`. Extra-chunk deletion (`delete_message`) is protected by flood-wait retry. By default the queue is pure in-memory; optional disk persistence (`WUWATERM_CHANNEL_QUEUE_PERSIST=1`) writes with `0600` permissions, enforces TTL and max-size caps, wipes post text immediately on completion/failure/unknown/expiration, and never writes post text to logs, unknown records, or `/status`. Administrators can inspect, explicitly resend (by replying to the original post in-group), or discard unknown records via `/status unknown`.

## Commands (P1)

`/help` and `/start` print the same list inside Telegram, including who may use each command. A chat the owner adds the bot to is authorized automatically; if someone else adds it, the bot leaves unless the owner authorizes that chat with `/grant`. Translate commands in a group are admin-only until a group admin runs `/public on`.

| Command | What it does |
| --- | --- |
| `/tr [--to en\|zh] <text>` | Dictionary-first translation. Replying to a message with `/tr` translates that message. Multi-segment long text shows one throttled progress message, edited in place and removed before the answer. |
| `/term` | Same as `/tr`. |
| `/sentence [--to en\|zh] <sentence>` | Whole-sentence input; same pipeline as `/tr`. Replying with `/sentence` translates that message. |
| `/sent` | Same as `/sentence`. |
| `/kb <term or name>` | Term and knowledge lookup with no model call: official Chinese/English/Japanese/Korean surfaces and category, ranked candidates, and related knowledge-base entries with their source and relations. When Core offers `knowledge-inspect-v1` it answers with a four-state result (official, retrieval candidate, not recorded, knowledge base unavailable), dossier summaries, senses, phrases, relations and bilingual examples; dictionary candidates remain available when the knowledge base is offline. Replying to a message with `/kb` looks up that message's text. |
| `/review` (alias `/check`) | Reviews a translation against its source; see [Reviewing a translation](#reviewing-a-translation). `/review last` returns to the previous result. |
| `/about` | Dictionary source, pinned commit, term count, rate limit and whether a model is configured. |
| `/status` | Owner-only runtime status (including when the last channel update arrived, why recent posts got no translation, sanitized channel queue, unknown delivery counts/reasons, and Core backend stats). Other callers get no reply. `/status unknown [list\|resend\|discard]` lets the owner (or an authorized group admin for their own group) inspect and explicitly dispose of `delivery_unknown` records. |
| `/public on\|off\|status` | Group admins only, in groups: open the translate commands to every member, or restore admins-only. |
| `/grant`, `/revoke` | Owner-only group authorization: `/grant` authorizes the current group, `/grant <chat_id>` by id, `/grant list` lists them; `/revoke` removes the current group and leaves it. |

Translation in a private chat is owner-only.

Without `--to`, `/tr`, `/term` and `/sentence` pick the direction themselves: text with no CJK character goes to Chinese, and text with CJK characters goes to Chinese only when its Latin letters outnumber the CJK characters more than four to one (an English paragraph with one Chinese term is translated into Chinese). Screenshot wrapper markers (`[spoiler]`, `(WW 3.4)`, `[Wuthering Waves 3.7]`, quote bars) are removed via Core's native `strip_telegram_wrapper_noise` on plain paths; a formatted message's HTML is translated as written, markers included. Prose that only looks like a marker, such as `>50% Energy Regen` or `#spoilersafe ...`, is kept.

## Requirements

- Python 3.11 or later.
- A reachable Core HTTP API (0.32.2 or later) and a device with translate and meta scopes.
- The Python dependencies pinned below.
- A Telegram bot token. Configure model credentials and knowledge databases on Core.

## Installation from verified artifacts

Download the pinned Core wheel and the pinned native kernel wheel through the lock and the Telegram wheel from its release, and obtain the Telegram wheel's SHA-256 from that release's `SHA256SUMS`. From a checkout of this repository:

```sh
python3 -m venv .venv
python3 scripts/fetch_core.py --lock core-lock.json --output-dir artifacts
.venv/bin/python scripts/install_verified.py --lock core-lock.json \
  --core artifacts/<core-wheel> --native artifacts/<native-kernel-wheel> \
  --telegram artifacts/<telegram-wheel> --telegram-sha256 <verified-telegram-sha256>
.venv/bin/python -m pip check
```

All wheel hashes and metadata are checked before pip starts. Pip installs Core, the native kernel and Telegram with `--no-deps` and installs the pinned PyPI runtime dependencies from `requirements.lock` with `--require-hashes`. An explicit local build may instead pass `--local-core-wheel`/`--local-core-sha256` and an optional `--local-native-wheel`/`--local-native-sha256`. The lock and the release checksum record are the trust roots; a checksum taken only from the same untrusted download does not establish provenance. See [artifact verification](docs/artifact-verification.md).

Set the environment variables needed by your deployment using [the example](deploy/env.example), then start the bot:

```sh
# HTTP Core mode (no local terms.db required):
WUWATERM_CORE_MODE=http WUWATERM_CORE_API_URL=http://127.0.0.1:8788 \
  WUWATERM_STATE_DIR=state .venv/bin/wuwaterm-telegram
```

`TELEGRAM_BOT_TOKEN` is required. `OWNER_USER_ID` controls owner-only commands and private translation access; without it, private translation is refused. Set `WUWATERM_CORE_API_URL` to a reachable HTTP(S) endpoint and `WUWATERM_CORE_API_TOKEN` to the device token. Both `http` and the default `auto` require the URL. Replace `local` with `http` before upgrading. Keep credentials out of the repository and logs.

## Reviewing a translation

`/review` (alias `/check`) checks a translation against its source. Give it the pair in one of three ways:

1. Reply to the source message and write the translation after the command.
2. Put the source, a line containing only `---`, and the translation in one message.
3. Reply to a recent `/tr` result (kept in memory for 30 minutes).

The result has two separate parts: dictionary findings (deterministic; a "surface match" only says that an official form appears) and, when enabled, semantic issues from the model (experimental, can be wrong; shown with the reason and a suggested change inside an expandable quote). Semantic review is off by default in Core (`WUWATERM_SEMANTIC_REVIEW_ENABLED`) and needs a configured model; while it is off `/review` gives the dictionary findings and says semantic issues are not enabled. Buttons under the result step through the issues, accept a suggestion and build a revised translation. `/review last` points back to your own previous result, or to the newest one in the chat if you have none. After a model translation, `/tr` adds a "审校这段译文" button when the model track is on, and a "查词条" button when the dictionary had no entry (both live on the same 30-minute in-memory record; a dictionary miss no longer appends any technical note to the translation itself).

Texts over 2,000 characters are paired by [segmentation-v1](https://github.com/My-Denia/WuwaTerm/blob/main/docs/segmentation-v1.md) and reviewed one segment at a time, at most 12 per command. When the two sides cannot be paired the bot says so and asks for a blank line at matching places; it never guesses. Long `/tr` texts follow the same segmentation in Core, keep the sender's blank lines and carry the previous segment as context. Review state is memory-only (30 minutes, five per chat). Content already under review is not reviewed twice: another member who submits the same pair is queued and receives her own result and buttons when that review finishes. Each result keeps its own 30 minutes for its buttons, while a computed report is reused for at most 30 minutes from when the model answered. If a result cannot be sent, its notice carries a button that sends the stored result again without a new review. Only a send that provably never reached Telegram is retried automatically: a connection that never opened is retried once, while a timeout or a connection that broke after the request went out is not retried, because Telegram may already have posted it. Those notices say the outcome is unknown and that resending may show the result twice. Semantic review sends both texts to the configured model. Channel auto-translation has no interactive `/review` track (it uses zero-cost deterministic structural checks instead). Core assumptions and limits: [docs/review-core-contract.md](docs/review-core-contract.md).

## State and recovery

The bot stores `chat_settings.json` and `channel_replies.json` in `WUWATERM_STATE_DIR` (the container uses `/app/state`). Mount a persistent volume there. Individual overrides are `WUWATERM_SETTINGS_PATH` and `WUWATERM_CHANNEL_REPLY_INDEX_PATH`. For upgrades, `--db` and `WUWATERM_DB_PATH` still locate adjacent legacy state files. The bot never opens the database. If a state directory is configured it copies legacy files only to missing targets. Without one it keeps the adjacent layout.

To answer "why was this channel post not translated?" after a container rebuild, `channel_replies.json` also keeps `last_channel_update` (when the last channel update arrived) and `missed_posts`, at most 200 rows: the post's publish time, the outcome (`rule`, `capacity`, `failed` or `delivery`), a reason code, the text length, whether it was an edit, and the media type. Rows hold no text, links or message, chat or user ids. A later delivery of the same post removes its row as long as the bot has not restarted in between. `/status` summarizes the last 7 days; read the file to look up one post. No row is written for a post the process was killed while handling, a post starting with one of the bot's commands (the command handler takes it) or a message that is not an automatic forward from a channel. Older releases ignore both keys and drop them on their next save.

The channel retry queue is pure in-memory by default (`WUWATERM_CHANNEL_QUEUE_PERSIST=0`) and only persists to `channel_queue.json` (mode `0600`, `QUEUE_SCHEMA_VERSION = 1`) when `WUWATERM_CHANNEL_QUEUE_PERSIST=1` is explicitly set. Setting `WUWATERM_CHANNEL_SAMPLES_PATH` additionally appends each delivered channel post and its sent translation to that JSONL file (mode `0600`); leave it unset to keep post text out of state. For edits replayed from the queue the real edit time is unknown, so `post_date` and `latency_ms` are null.

**Persistence limitation & v0.7.0 rollback notes:** When disk persistence is off (the default), `delivery_unknown` records live only in the current process memory; cross-restart duplicate-send protection applies only to deployments with `WUWATERM_CHANNEL_QUEUE_PERSIST=1`. When persistence is on and an existing `channel_queue.json` is unreadable, corrupt, or has an unsupported schema, the queue fails closed (preserving the corrupt file intact, surfacing the reason in `/status`, and blocking channel deliveries until the owner inspects it or runs `/status unknown reset-corrupt`). On disk, `channel_queue.json` keeps schema version `1` (`tasks` holds only `pending`/`translating`, `deliveries` holds body-free `delivering`/`delivery_unknown` records, edits buffered during `delivering` are isolated under `delivery_supersede` rather than top-level `supersede`, and `channel_replies.json` keeps version `1` with an optional `observed` list that older versions ignore). Rolling back to `v0.7.0` with a new queue file preserves pending tasks because `v0.7.0` ignores both `deliveries` and `delivery_supersede` and does not replay unknown tasks or their buffered edits from the queue; however, the next save by `v0.7.0` drops those fields, so a rolled-back `v0.7.0` process cannot prevent a later post edit from triggering a duplicate send. Back up `channel_queue.json` and resolve pending `/status unknown` records before rolling back.

Before moving or upgrading, stop the bot and back up the bot state files, including any explicitly configured paths. Restore those files to their original locations when rolling back. Keep the old release and its matching Core artifact available. Do not overwrite a current state file with an old backup without first preserving the current file.

To validate a state file without starting the bot, pass its actual path and kind:

```sh
python -m wuwaterm_telegram.state_validation /path/to/settings.json chat-settings
python -m wuwaterm_telegram.state_validation /path/to/replies.json channel-replies
```

The command reads the specified file without modifying it. It exits with 0 for valid state, 1 for a missing, unreadable or invalid file, and 2 for incorrect command usage. The kind is required even when using a default filename.

The offline operations command can report the effective state paths before migration:

```sh
python -m wuwaterm_telegram.operations state-plan --db data/terms.db
```

It uses the bot's environment and path precedence, reports each file by kind and says whether an existing legacy file would be copied or an existing target validated. It does not copy, validate file contents, lock or change the files; results describe a moment in time and must be rechecked when the bot is stopped. Without mounts the command only plans paths. For a container, supply `--mount` for each actual mount as a JSON object with absolute `container` and `host` paths and a boolean `read_only`. Host paths must be the backing directories visible to the checking process. Run the check with the runtime's environment, effective user and working directory, so relative paths have the same meaning; on the host, that environment includes the image default `WUWATERM_STATE_DIR=/app/state` unless the deployment overrides it.

The check uses the most specific container mount for direct paths. It follows links within that mount using container path semantics, but reports `unsupported mount traversal` when a link or `..` crosses a declared mount boundary, escapes a mount, loops, or cannot be established safely. It checks existing target readability, the actual replacement directory and the settings lock; a legacy file must be readable only when it would be copied, and a dangling destination symlink is refused when a copy is needed. Metadata checks do not guarantee a later write or prevent filesystem and permission changes.

`python -m wuwaterm_telegram.operations identity` reports installed Telegram and Core versions. In the supplied container image it also checks the retained wheels against the supplied lock/checksum and reports their digests. These checks do not establish that the lock or checksum is trustworthy: verify them against the intended release. A build-supplied source revision is reported as a claim, not proof that a wheel came from that source. The command does not test whether a running bot is ready.

For a container, set `WUWATERM_POLL_HEALTH=1` to enable polling health. Compose supplies a private tmpfs at `/run/wuwaterm-telegram` for the transient record. From the same container and user, run:

```sh
docker compose -f deploy/docker-compose.yml exec -T wuwaterm-telegram \
  python -B -m wuwaterm_telegram.operations health
```

The health command checks Core metadata and capabilities. With WUWATERM_POLL_HEALTH=1 it also checks SDK polling evidence under Linux, including stale or missing records. The default maximum age is 90 seconds.

## Container

The image contains only the bot runtime and installs the same verified wheels, including the native kernel. Prepare a minimal build context with the reviewed lock and verified artifacts:

```sh
python3 scripts/prepare_docker_context.py --lock core-lock.json \
  --core artifacts/<core-wheel> --native artifacts/<native-kernel-wheel> \
  --telegram artifacts/<telegram-wheel> --telegram-sha256 <verified-telegram-sha256> \
  --output-dir artifacts/docker-context
cp deploy/env.example .env
# Fill in the required values without committing .env.
docker compose -f deploy/docker-compose.yml up --build -d
```

For an offline or local build, pass one explicit Core wheel instead of the lock: `--local-core-wheel <wheel> --local-core-sha256 <sha256>` replaces `--lock`/`--core`. The wheel must match that hash and satisfy the `wuwaterm` semver range in `pyproject.toml`; the committed lock is not read or changed, and the context carries no lock. Build it with the printed `--build-arg CORE_WHEEL_SHA256=<sha256>`; the image then records no reviewed Core lock.

The final image layer only adds `/usr/local/share/wuwaterm/install-probe.json`, a build-time report of the installed files and their SHA-256 values for `wuwaterm` and `wuwaterm-telegram`.

An optional `WUWATERM_SOURCE_REVISION` build argument may be supplied as a full lowercase commit SHA after verifying the wheel provenance. The image records it as an unverified claim. Compose keeps API Web credentials out of the bot container even when a shared `.env` contains them.

Compose mounts only the writable state directory. Use a shared Docker network address for Core or host networking for same-host loopback. Stop the old poller before replacing it. Migrate any state files kept beside the old database into state/ before removing its mount.

## Channel quality sampling

`scripts/channel_quality.py` evaluates a copied `terms.db` and optional `knowledge.db` through the same HTTP client as the bot. It runs Core in the evaluation process using ASGI transport and a temporary device store. Model requests use the evaluation environment's Core settings.

- **Production line**: seed channel posts from `posts.jsonl` in the data directory and delivered production samples, with no reference translation. Selection follows the production classifier alone (its length and language thresholds already drop pure chatter); there is no official-term gate. `translate` records `official_terms` (the count of distinct terms the translator's `lock_terms` locks on the source, locked terms only, references not counted); `judge` computes it for delivered production rows that lack it. The report groups dictionary-track results by `official_terms >= 1`, `= 0`, and unknown (a judgment row without the tag) while semantic-track results cover all reviewable rows, with each row's first completed round as both numerator and denominator. Latency statistics are computed from the delivered samples alone, never from the reviewed subset: per origin the report prints the denominator, p50, p90, p95 and the count of rows with a null `latency_ms`, once for every delivery and once for the per-post latest version that the semantic join uses, so review progress or an unreviewable sample cannot shrink the latency denominator. `translate` rebuilds the HTML path the way production extracts it (escaped text normalized as Telegram HTML) and runs the production channel input path with the production call plan and execution budget. Delivered production samples live at the path set by `WUWATERM_CHANNEL_SAMPLES_PATH` and are read with `judge --samples <path>`. `judge` reviews each sample with the dictionary and semantic tracks (`--rounds` repetitions; the report gives per-round and stable issue rates, with the stable rate's denominator limited to samples that have at least 2 completed rounds counted once per valid round number and its denominator printed as `n=`). A sample is skipped only when every one of its required `--rounds` rounds has `semantic_state == done` for the same `sample_version` and content fingerprint of `(source, translation, direction)` (or it is recorded unreviewable); judgments without a matching fingerprint, including older records without one, are re-reviewed. Rerunning after a partial, failed, or missing round reuses completed rounds, sends only the missing round numbers, keeps completed higher-numbered rounds when a smaller `--rounds` is requested, merges them into a new judgment row, and keeps exiting nonzero until all requested rounds are done (completed rounds are also persisted when a quota stop interrupts a sample). A sample whose review has no ready pair or more than 12 ready pairs (the production /review limits) is recorded as unreviewable with its reason: the report counts it separately by reason (`no ready pair` vs `more than 12 ready pairs`) and excludes it from semantic denominators. Term-track findings are counted by `(verdict, reason)` from the first round only (the term track is deterministic, so later rounds are not multiplied in), with an evaluable denominator excluding `not_evaluated` findings; rows whose findings are all `no_target_region` are counted separately as term-track not evaluable.
- **Corpus accuracy line**: documents with official references (sets A, H3 and N) and community posts (set B), ingested from a private corpus directory passed with `--corpus-dir`. `ingest` packs each document into chunks sized by the target-side review limit: documents the production channel classifier sends zh→en are chunked to at most `SEGMENT_LIMIT // 4.5` (400) chars (measured zh→en expansion reached 4.14×, so 400×4.14≈1656 < 1800; paragraph-count chunking would not help single-paragraph documents), while en→zh documents keep `SEGMENT_LIMIT` (1800) chars; an oversize paragraph splits at sentence boundaries, and a single sentence over the limit is hard-cut at whitespace or a comma-class mark — cross-chunk context is lost, a deliberate eval-tool tradeoff so every row can be reviewed, while production channel posts are translated whole and unaffected; `translate` and `judge` then run as above, and `judge` additionally records reference-gated deterministic checks (a dictionary conflict counts as an omission only when the official form appears in the full reference). The report computes the H3 name score from each sample's source, translation, names and direction (spellings of one name merge by summing; hits are per-name `min(source, translation)` counts). Corpus reports print only ids and counts, never document text.

Keep the corpus directory outside every repository worktree; no corpus path is hard-coded in the tool. `posts.jsonl` in the data directory is one JSON object per line: `{"post_id": int, "post_date": str, "text": str}`. Corpus files are one JSON object per line: `{"id": str, "set": str, "level": str | null, "source": str, "reference": str | null, "names": [{"zh": str, "en": [str, ...]}] | null}`. Samples use the `channel-sample-v1` schema with `origin` set to `history`, `production` or `corpus`; corpus rows also carry `reference` and `names`; history rows carry both as null, delivered production rows omit them.

```sh
python scripts/channel_quality.py --data-dir data/channel-quality ingest --corpus-dir <corpus-dir>
python scripts/channel_quality.py --data-dir data/channel-quality translate --limit 50
python scripts/channel_quality.py --data-dir data/channel-quality judge --limit 50 --rounds 3
python scripts/channel_quality.py --data-dir data/channel-quality report
```

Install the Core API extra in the offline evaluation environment. FastAPI is also needed to run the API tests. The bot image does not include it. Copy the production databases into the data directory first. `ingest` never reads its own `corpus.jsonl` output, so re-running it is idempotent. `translate --limit N` excludes already-sampled rows first, then takes corpus rows and recent posts together up to the shared `N`. `translate` and `judge` exit nonzero on a quota stop or any failure; `judge` only exits zero after every requested round of every sample is complete. All posts, corpus rows, samples, judgments and reports stay under `--data-dir` (`data/` is gitignored) and are never committed. `translate`/`judge` refuse to start during DeepSeek peak hours (Mon–Fri 01:00–04:00 and 06:00–10:00 UTC) unless `--allow-peak` is passed, and `judge` needs `WUWATERM_SEMANTIC_REVIEW_ENABLED=1` with the usual `WUWATERM_OPENAI_*` settings. If your gateway needs extra request headers, point `WUWATERM_OPENAI_BASE_URL` at a local forwarding proxy.

## Dependency audit

CI audits the dependency set the container installs for critical and high advisories, on changes to the resolver inputs and weekly. See [dependency advisory audit](docs/dependency-audit.md) for what is audited, what fails the run, what it does not cover and how to run it locally.

## Continuous integration

`.github/workflows/ci.yml` is the only workflow that builds and checks the product. A push to `main` runs every layer, and a release tag reaches the same file through `release.yml`, which calls it, so a tag never starts a second copy of these jobs. A pull request is routed by the paths it touches:

- documentation (`README.md`, `docs/`, `PROVENANCE.md`, `LICENSE`, `assets/`): no test or build job;
- the adapter's own logic and its tests (`src/wuwaterm_telegram/` apart from the Core files in the next line, `tests/`): the suite and `ruff` against the source tree, with the locked Core wheels restored from a cache keyed by `core-lock.json`;
- packaging, dependencies, the Core pin, the Core client, compatibility, identity and review-boundary files, `scripts/`, `deploy/` and `.github/`: the locked wheel and sdist with the install probe, then a sealed bundle handed to the pinned Core.

A path the route does not recognise widens the run to the full layer. `ci-gate` then requires exactly the layers the route asked for and fails the run when one is missing, so it is the check to make required. Both build jobs print the Core tag and source commit together with the Telegram commit they verified.

## Source and license

The extraction sources are recorded in [PROVENANCE.md](PROVENANCE.md). The code is available under the [MIT License](LICENSE). Wuthering Waves and its game terminology belong to their respective owners; this independent fan project is not affiliated with or endorsed by Kuro Games.
