"""Zero-network unit tests for CoreBackend / HttpCoreBackend capability negotiation."""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from wuwaterm.application import (
    ContextBefore,
    SentenceTranslator,
    TermService,
    TranslationContext,
)
from wuwaterm_telegram.core_backend import (
    CAP_DICTIONARY_FALLBACK,
    CAP_DICTIONARY_IDENTITY,
    CAP_HYBRID_RAG,
    CAP_KNOWLEDGE_RETRIEVAL,
    CAP_PROTECTED_TRANSLATION,
    CAP_SEMANTIC_REVIEW,
    CAP_STRUCTURE_CHECK,
    CAP_TRANSLATION_CONTEXT,
    CAPABILITY_TOKEN_RE,
    CoreBackendError,
    CoreLocalizedTerm,
    HttpCoreBackend,
    HttpReviewBackend,
    LocalCoreBackend,
)
from wuwaterm_telegram.review_backend import ReviewBackendError


def _meta_payload() -> dict:
    """Exact published 11-key /v1/meta payload (Web 0.7.0 exactKeys contract)."""
    return {
        "service_version": "0.16.0",
        "api_version": "v1",
        "schema_version": "2",
        "source_profile": "official",
        "source_commit": "8565b48b628addb6a01569cee00503f1547077c8",
        "source_game_version": "3.7",
        "source_resource_version": None,
        "source_changelist": None,
        "term_count": 42,
        "llm_configured": True,
        "request_id": "req-meta-1",
    }


def test_capability_tokens_follow_kebab_case_contract():
    for token in (
        CAP_PROTECTED_TRANSLATION,
        CAP_TRANSLATION_CONTEXT,
        CAP_DICTIONARY_FALLBACK,
        CAP_KNOWLEDGE_RETRIEVAL,
        CAP_HYBRID_RAG,
        CAP_STRUCTURE_CHECK,
        CAP_SEMANTIC_REVIEW,
        CAP_DICTIONARY_IDENTITY,
    ):
        assert CAPABILITY_TOKEN_RE.fullmatch(token)
        assert "_" not in token


def test_http_backend_negotiates_capabilities_strictly_via_capabilities_endpoint():
    seen_paths: list[str] = []
    seen_auth: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        seen_auth.append(request.headers.get("Authorization"))
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [
                        CAP_TRANSLATION_CONTEXT,
                        CAP_STRUCTURE_CHECK,
                        CAP_DICTIONARY_IDENTITY,
                        CAP_PROTECTED_TRANSLATION,
                        "bad_underscore_token",  # must be ignored
                    ],
                    "request_id": "req-cap-1",
                },
            )
        if request.url.path == "/v1/dictionary":
            return httpx.Response(
                200,
                json={
                    "revision": "a" * 64,
                    "schema_version": "2",
                    "source_commit": "8565b48b628addb6a01569cee00503f1547077c8",
                    "source_game_version": "3.7",
                    "term_count": 42,
                    "request_id": "req-dict-1",
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            api_token="secret-device-token",
            transport=httpx.MockTransport(handler),
        )
        try:
            meta = await backend.probe_capabilities()
            assert meta.backend_kind == "http"
            assert meta.service_version == "0.16.0"
            assert meta.dictionary_revision == "a" * 64
            assert CAP_TRANSLATION_CONTEXT in meta.capabilities
            assert CAP_PROTECTED_TRANSLATION in meta.capabilities
            assert "bad_underscore_token" not in meta.capabilities
            # Cached on second call within TTL.
            await backend.probe_capabilities()
        finally:
            await backend.aclose()

    asyncio.run(exercise())
    assert seen_paths == ["/v1/meta", "/v1/capabilities", "/v1/dictionary"]
    assert all(val == "Bearer secret-device-token" for val in seen_auth)


def test_http_backend_degrades_gracefully_when_capabilities_endpoint_is_404():
    sent_bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(404, json={"error": {"code": "invalid_request"}})
        if request.url.path == "/v1/translations":
            body = json.loads(request.content)
            sent_bodies.append(body)
            return httpx.Response(
                200,
                json={
                    "kind": "llm",
                    "text": "Jinhsi arrived.",
                    "direction": "en",
                    "dictionary_miss": False,
                    "request_id": "req-tr-1",
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            meta = await backend.probe_capabilities()
            assert meta.capabilities == frozenset()

            # Context is omitted when translation-context-v1 is not advertised.
            outcome = await backend.translate_text(
                "今汐来了。",
                to_chinese=False,
                context=TranslationContext(
                    before=ContextBefore(source="前文", target="Prev")
                ),
            )
            assert outcome.text == "Jinhsi arrived."
            assert "context" not in sent_bodies[0]

            # HTML degrades cleanly to plain when protected-translation-v1 is absent.
            html_out = await backend.translate_protected_html(
                "<b>今汐</b>来了。", to_chinese=False
            )
            assert html_out.text == "Jinhsi arrived."
            assert html_out.markup_used is False
            assert "protected_text" not in sent_bodies[1]
            assert sent_bodies[1]["text"] == "今汐来了。"

            # Structure checks fall back locally when structure-check-v1 is absent.
            checks = await backend.check_structure([("ATK +20%", "攻击力 +10%")])
            assert len(checks) == 1
            assert "number_missing" in checks[0].rule_ids
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_uses_opt_in_protected_translation_and_context_when_negotiated():
    sent_bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [
                        CAP_TRANSLATION_CONTEXT,
                        CAP_PROTECTED_TRANSLATION,
                        CAP_DICTIONARY_FALLBACK,
                        CAP_STRUCTURE_CHECK,
                        CAP_SEMANTIC_REVIEW,
                    ],
                    "request_id": "req-cap-2",
                },
            )
        if request.url.path == "/v1/translations":
            body = json.loads(request.content)
            sent_bodies.append(body)
            if "protected_text" in body:
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": "Jinhsi arrived.",
                        "direction": "en",
                        "dictionary_miss": True,
                        "request_id": "req-tr-html",
                        "visible_segments": ["", "Jinhsi", " arrived."],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "kind": "llm",
                    "text": "Translated plain.",
                    "direction": "en",
                    "dictionary_miss": False,
                    "request_id": "req-tr-plain",
                },
            )
        if request.url.path == "/v1/structure-checks":
            return httpx.Response(
                200,
                json={
                    "request_id": "req-sc-1",
                    "check_version": "structure-check-v1",
                    "checks": ["empty_target", "numbers", "placeholders", "paragraphs"],
                    "segments": [
                        {
                            "index": 0,
                            "segment_id": None,
                            "findings": [{"rule_id": "number_missing"}],
                            "omitted_findings": 0,
                            "layout": {
                                "source_paragraphs": 1,
                                "target_paragraphs": 1,
                                "source_lines": 1,
                                "target_lines": 1,
                            },
                        }
                    ],
                },
            )
        if request.url.path == "/v1/terms":
            return httpx.Response(
                200,
                json={
                    "query": "今汐",
                    "matches": [
                        {
                            "zh": "今汐",
                            "en": "Jinhsi",
                            "category": "character",
                            "score": 100.0,
                            "reason": "exact",
                        }
                    ],
                    "request_id": "req-terms-1",
                },
            )
        if request.url.path == "/v1/reviews":
            return httpx.Response(
                200,
                json={
                    "request_id": "req-rev-1",
                    "source_revision": "a" * 64,
                    "target_revision": "b" * 64,
                    "rule_version": "review-v2",
                    "dictionary": {"schema_version": "2", "source_commit": "x", "term_count": 1},
                    "coverage": {"evaluated": 1, "not_evaluated": 0, "rules": []},
                    "findings": [
                        {
                            "id": "f1",
                            "verdict": "verified_constraint",
                            "rule_id": "exact",
                            "source_span": {"start": 0, "end": 2, "text": "今汐"},
                            "target_span": {"start": 0, "end": 6, "text": "Jinhsi"},
                            "candidates": [],
                            "candidates_truncated": False,
                        }
                    ],
                    "truncated": False,
                },
            )
        if request.url.path == "/v1/semantic-reviews":
            return httpx.Response(
                200,
                json={"status": "complete", "issues": []},
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            ctx = TranslationContext(
                before=ContextBefore(source="第一段", target="Para 1")
            )
            html_out = await backend.translate_protected_html(
                "<b>今汐</b>来了。", to_chinese=False, context=ctx
            )
            assert html_out.markup_used is True
            assert html_out.dictionary_miss is True
            assert html_out.text == "<b>Jinhsi</b> arrived."
            assert "protected_text" in sent_bodies[0]
            assert sent_bodies[0]["context"]["before"] == {
                "source": "第一段",
                "target": "Para 1",
            }

            plain_out = await backend.translate_text(
                "今汐来了。",
                to_chinese=False,
                context=ctx,
                allow_dictionary_fallback=True,
            )
            assert plain_out.text == "Translated plain."
            assert sent_bodies[1]["fallback"] == "dictionary"

            assert await backend.lookup_exact("今汐", to_chinese=False) == "Jinhsi"

            checks = await backend.check_structure([("ATK +20%", "ATK")])
            assert checks[0].rule_ids == ("number_missing",)

            review_adapter = HttpReviewBackend(backend)
            assert review_adapter.semantic_available() is True
            term_rev = await review_adapter.term_review("今汐", "Jinhsi", "en")
            assert term_rev.verified == 1
            sem = await review_adapter.semantic_review(
                "今汐", "Jinhsi", direction="en", explain_language="zh", context_before=None
            )
            assert sem["status"] == "complete"
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_errors_never_leak_token():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(401, json={"error": {"code": "unauthorized"}})
        raise AssertionError(f"unexpected: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            api_token="super-secret-token-xyz",
            transport=httpx.MockTransport(handler),
        )
        try:
            with pytest.raises(CoreBackendError) as exc:
                await backend.probe_capabilities()
            assert exc.value.code == "unauthorized"
            assert "super-secret-token-xyz" not in str(exc.value)
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_review_backend_refuses_semantic_when_capability_absent():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(200, json={"api_version": "v1", "capabilities": [], "request_id": "r1"})
        raise AssertionError(f"unexpected: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            await backend.probe_capabilities()
            review_adapter = HttpReviewBackend(backend)
            assert review_adapter.semantic_available() is False
            with pytest.raises(ReviewBackendError) as exc:
                await review_adapter.semantic_review(
                    "a", "b", direction="en", explain_language="zh", context_before=None
                )
            assert exc.value.code == "llm_unavailable"
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_local_core_backend_smoke(sample_db):
    async def exercise() -> None:
        service = TermService(sample_db)
        translator = SentenceTranslator(sample_db)
        backend = LocalCoreBackend(service, translator)
        try:
            meta = await backend.probe_capabilities()
            assert meta.backend_kind == "local"
            assert CAP_TRANSLATION_CONTEXT in meta.capabilities
            assert CAP_STRUCTURE_CHECK in meta.capabilities
            assert await backend.lookup_exact("今汐", to_chinese=False) == "Jinhsi"
            checks = await backend.check_structure([("攻击力提升 20%", "ATK +20%")])
            assert checks[0].rule_ids == ()
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_non_json_capabilities_200_degrades_safely():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                text="<html>proxy gateway ok</html>",
                headers={"content-type": "text/html"},
            )
        raise AssertionError(f"unexpected: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            meta = await backend.probe_capabilities()
            assert meta.service_version == "0.16.0"
            assert meta.capabilities == frozenset()
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_wires_channel_commands_and_review_without_local_llm(
    monkeypatch, sample_db
):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from wuwaterm_telegram.bot import (
        ADMIN_CACHE_KEY,
        CHANNEL_REPLY_INDEX_KEY,
        CHAT_SETTINGS_KEY,
        CONFIG_KEY,
        CORE_BACKEND_KEY,
        RATE_LIMITER_KEY,
        REJECT_LIMITER_KEY,
        SERVICE_KEY,
        TRANSLATOR_KEY,
        AdminStatusCache,
        BotConfig,
        ChannelReplyIndex,
        PerChatRateLimiter,
        create_application,
        sentence_command,
        term_command,
    )
    from wuwaterm_telegram.channel import channel_post_handler
    from wuwaterm_telegram.review_bot import REVIEW_BACKEND_KEY
    from wuwaterm_telegram.settings import ChatSettings

    for env_var in (
        "WUWATERM_OPENAI_BASE_URL",
        "WUWATERM_OPENAI_API_KEY",
        "WUWATERM_OPENAI_MODEL",
    ):
        monkeypatch.delenv(env_var, raising=False)

    seen_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [
                        CAP_PROTECTED_TRANSLATION,
                        CAP_TRANSLATION_CONTEXT,
                    ],
                    "request_id": "req-cap-wire",
                },
            )
        if request.url.path == "/v1/terms":
            return httpx.Response(
                200,
                json={"query": "x", "matches": [], "request_id": "req-terms-wire"},
            )
        if request.url.path == "/v1/translations":
            body = json.loads(request.content)
            if "protected_text" in body:
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": "Remote HTTP HTML translation.",
                        "direction": "en",
                        "dictionary_miss": True,
                        "request_id": "req-tr-html",
                        "visible_segments": ["", "Remote HTTP HTML", " translation."],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "kind": "llm",
                    "text": "Remote HTTP plain translation.",
                    "direction": "en",
                    "dictionary_miss": False,
                    "request_id": "req-tr-plain",
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    class _FakeMsg:
        def __init__(self, msg_id: int, text: str, text_html: str | None = None):
            self.message_id = msg_id
            self.text = text
            self.caption = None
            self.text_html = text_html if text_html is not None else text
            self.caption_html = None
            self.entities = ()
            self.date = datetime.now(timezone.utc)
            self.edit_date = None
            self.reply_to_message = None
            self.replies: list[tuple[str, str | None]] = []

        async def reply_text(self, text: str, **kwargs):
            self.replies.append((text, kwargs.get("parse_mode")))
            return SimpleNamespace(message_id=self.message_id + 100)

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            config = BotConfig(owner_user_id=11, channel_llm_calls_per_minute=20)
            settings = ChatSettings(sample_db.parent / "http_chat_settings.json")
            settings.allow(-2001)
            bot_data = {
                SERVICE_KEY: TermService(sample_db),
                TRANSLATOR_KEY: SentenceTranslator(sample_db),
                CORE_BACKEND_KEY: backend,
                CONFIG_KEY: config,
                RATE_LIMITER_KEY: PerChatRateLimiter(limit=10),
                REJECT_LIMITER_KEY: PerChatRateLimiter(limit=10),
                ADMIN_CACHE_KEY: AdminStatusCache(),
                CHANNEL_REPLY_INDEX_KEY: ChannelReplyIndex(ttl_seconds=3600.0),
                CHAT_SETTINGS_KEY: settings,
            }
            ctx = SimpleNamespace(
                args=[],
                bot=SimpleNamespace(),
                application=SimpleNamespace(bot_data=bot_data),
            )

            # 1. Channel post translates via HTTP Core even with local LLM unset.
            ch_msg = _FakeMsg(8001, "今汐技能说明", "<b>今汐</b>技能说明")
            ch_update = SimpleNamespace(
                update_id=8001,
                effective_message=ch_msg,
                effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
                effective_user=None,
            )
            await channel_post_handler(ch_update, ctx)
            assert ch_msg.replies == [("<b>Remote HTTP HTML</b> translation.", "HTML")]

            # 2. /tr translates via HTTP Core even with local LLM unset.
            tr_msg = _FakeMsg(8002, "/tr 今汐释放共鸣解放")
            tr_ctx = SimpleNamespace(
                args=["今汐释放共鸣解放"],
                bot=SimpleNamespace(),
                application=SimpleNamespace(bot_data=bot_data),
            )
            tr_update = SimpleNamespace(
                effective_message=tr_msg,
                effective_chat=SimpleNamespace(id=11, type="private"),
                effective_user=SimpleNamespace(id=11),
            )
            await term_command(tr_update, tr_ctx)
            assert tr_msg.replies == [("Remote HTTP plain translation.", None)]

            # 3. /sentence translates via HTTP Core even with local LLM unset.
            sent_msg = _FakeMsg(8003, "/sentence 声骸系统已更新")
            sent_ctx = SimpleNamespace(
                args=["声骸系统已更新"],
                bot=SimpleNamespace(),
                application=SimpleNamespace(bot_data=bot_data),
            )
            sent_update = SimpleNamespace(
                effective_message=sent_msg,
                effective_chat=SimpleNamespace(id=11, type="private"),
                effective_user=SimpleNamespace(id=11),
            )
            await sentence_command(sent_update, sent_ctx)
            assert sent_msg.replies == [("Remote HTTP plain translation.", None)]
        finally:
            await backend.aclose()

    asyncio.run(exercise())
    assert "/v1/translations" in seen_paths

    # 4. create_application wires HttpCoreBackend + HttpReviewBackend when core_api_url is set.
    app = create_application(
        "123456:TESTTOKEN",
        sample_db,
        config=BotConfig(
            owner_user_id=11,
            core_api_url="http://127.0.0.1:8000",
        ),
    )
    assert isinstance(app.bot_data[CORE_BACKEND_KEY], HttpCoreBackend)
    assert isinstance(app.bot_data[REVIEW_BACKEND_KEY], HttpReviewBackend)
    asyncio.run(app.bot_data[CORE_BACKEND_KEY].aclose())


def test_http_channel_post_over_200_chars_skips_terms_and_translates(
    monkeypatch, sample_db
):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    from wuwaterm_telegram.bot import (
        ADMIN_CACHE_KEY,
        CHANNEL_REPLY_INDEX_KEY,
        CHAT_SETTINGS_KEY,
        CONFIG_KEY,
        CORE_BACKEND_KEY,
        RATE_LIMITER_KEY,
        REJECT_LIMITER_KEY,
        SERVICE_KEY,
        TRANSLATOR_KEY,
        AdminStatusCache,
        BotConfig,
        ChannelReplyIndex,
        PerChatRateLimiter,
    )
    from wuwaterm_telegram.channel import channel_post_handler
    from wuwaterm_telegram.settings import ChatSettings

    for env_var in (
        "WUWATERM_OPENAI_BASE_URL",
        "WUWATERM_OPENAI_API_KEY",
        "WUWATERM_OPENAI_MODEL",
    ):
        monkeypatch.delenv(env_var, raising=False)

    terms_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={"api_version": "v1", "capabilities": [], "request_id": "cap-200"},
            )
        if request.url.path == "/v1/terms":
            q = request.url.params.get("q", "")
            terms_calls.append(q)
            if len(q) > 200:
                return httpx.Response(
                    400,
                    json={"error": {"code": "invalid_request", "message": "too long"}},
                )
            return httpx.Response(
                400, json={"error": {"code": "invalid_request", "message": "bad"}}
            )
        if request.url.path == "/v1/translations":
            return httpx.Response(
                200,
                json={
                    "kind": "llm",
                    "text": "Translated 224-char channel post.",
                    "direction": "en",
                    "dictionary_miss": False,
                    "request_id": "req-tr-224",
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    class _FakeMsg:
        def __init__(self, msg_id: int, text: str):
            self.message_id = msg_id
            self.text = text
            self.caption = None
            self.text_html = text
            self.caption_html = None
            self.date = datetime.now(timezone.utc)
            self.edit_date = None
            self.replies: list[tuple[str, str | None]] = []

        async def reply_text(self, text: str, **kwargs):
            self.replies.append((text, kwargs.get("parse_mode")))
            return SimpleNamespace(message_id=self.message_id + 100)

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            config = BotConfig(owner_user_id=11, channel_llm_calls_per_minute=20)
            settings = ChatSettings(sample_db.parent / "http_224_settings.json")
            settings.allow(-2001)
            bot_data = {
                SERVICE_KEY: TermService(sample_db),
                TRANSLATOR_KEY: SentenceTranslator(sample_db),
                CORE_BACKEND_KEY: backend,
                CONFIG_KEY: config,
                RATE_LIMITER_KEY: PerChatRateLimiter(limit=10),
                REJECT_LIMITER_KEY: PerChatRateLimiter(limit=10),
                ADMIN_CACHE_KEY: AdminStatusCache(),
                CHANNEL_REPLY_INDEX_KEY: ChannelReplyIndex(ttl_seconds=3600.0),
                CHAT_SETTINGS_KEY: settings,
            }
            ctx = SimpleNamespace(
                args=[],
                bot=SimpleNamespace(),
                application=SimpleNamespace(bot_data=bot_data),
            )
            post_224 = "今汐技能说明" * 37 + "测试"
            assert len(post_224) == 224
            msg = _FakeMsg(8100, post_224)
            update = SimpleNamespace(
                update_id=8100,
                effective_message=msg,
                effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
                effective_user=None,
            )
            await channel_post_handler(update, ctx)
            assert terms_calls == []
            assert msg.replies == [("Translated 224-char channel post.", None)]

            # Even for <=200 chars, invalid_request from /v1/terms degrades to cache miss.
            assert await backend.lookup_exact("今汐测试", to_chinese=False) is None
            assert terms_calls == ["今汐测试"]
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_long_tr_uses_full_text_direction_for_all_segments(monkeypatch, sample_db):
    from wuwaterm_telegram.bot import TranslationRequest, _http_translation_reply

    sent_bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [CAP_TRANSLATION_CONTEXT],
                    "request_id": "cap-dir",
                },
            )
        if request.url.path == "/v1/translations":
            body = json.loads(request.content)
            sent_bodies.append(body)
            direction = body.get("to") or "zh"
            return httpx.Response(
                200,
                json={
                    "kind": "llm",
                    "text": f"seg-{len(sent_bodies)}-{direction}",
                    "direction": direction,
                    "dictionary_miss": False,
                    "request_id": f"req-{len(sent_bodies)}",
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    # First paragraph is purely English, followed by predominantly Chinese content.
    # Full-text rule: CJK is dominant (latin <= cjk * 4) -> overall direction must be to_en.
    en_lead = "Wuthering Waves patch notes overview. " * 25
    zh_body = "今汐在本次更新中调整了共鸣回路与共鸣解放的倍率数值。" * 80
    long_text = f"{en_lead}\n\n{zh_body}"
    assert len(long_text) > 2000

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            reply = await _http_translation_reply(
                backend,
                TranslationRequest(text=long_text, forced_to_chinese=None),
                input_limit=10000,
            )
            assert "seg-1-en" in reply.text
            assert "seg-2-en" in reply.text
            assert len(sent_bodies) >= 2
            assert all(b.get("to") == "en" for b in sent_bodies)
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_review_backend_recovers_semantic_capability_after_startup_failure():
    from wuwaterm_telegram.review_flow import run_review
    from wuwaterm_telegram.review_model import SEMANTIC_DONE, SEMANTIC_UNAVAILABLE

    now = [100.0]
    core_up = [False]
    cap_calls = [0]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            if not core_up[0]:
                return httpx.Response(503, json={"error": {"code": "llm_unavailable"}})
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            cap_calls[0] += 1
            if not core_up[0]:
                return httpx.Response(503, json={"error": {"code": "llm_unavailable"}})
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [CAP_SEMANTIC_REVIEW],
                    "request_id": f"cap-{cap_calls[0]}",
                },
            )
        if request.url.path == "/v1/reviews":
            return httpx.Response(
                200,
                json={
                    "request_id": "rev-1",
                    "source_revision": "a" * 64,
                    "target_revision": "b" * 64,
                    "rule_version": "review-v2",
                    "dictionary": {
                        "schema_version": "2",
                        "source_commit": "x",
                        "term_count": 1,
                    },
                    "coverage": {"evaluated": 1, "not_evaluated": 0, "rules": []},
                    "findings": [],
                    "truncated": False,
                },
            )
        if request.url.path == "/v1/semantic-reviews":
            return httpx.Response(
                200,
                json={
                    "review_version": "semantic-review-v1",
                    "status": "complete",
                    "issues": [],
                    "dropped_unanchored": 0,
                    "omitted_issues": 0,
                    "truncated_reason": None,
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            capability_retry_cooldown_seconds=15.0,
            transport=httpx.MockTransport(handler),
            clock=lambda: now[0],
        )
        review_backend = HttpReviewBackend(backend)
        try:
            # Startup capability probe fails while Core is down.
            with pytest.raises(CoreBackendError):
                await backend.probe_capabilities()
            assert review_backend.semantic_available() is False

            # Within cooldown (now=105), /review stays dictionary-only without hammering.
            now[0] = 105.0
            first_report = await run_review(review_backend, "今汐登场", "Jinhsi appears", "en")
            assert first_report.semantic_state == SEMANTIC_UNAVAILABLE
            assert cap_calls[0] == 0

            # Core recovers and cooldown elapses (now=120) -> /review automatically recovers.
            core_up[0] = True
            now[0] = 120.0
            second_report = await run_review(review_backend, "今汐登场", "Jinhsi appears", "en")
            assert second_report.semantic_state == SEMANTIC_DONE
            assert review_backend.semantic_available() is True
            assert cap_calls[0] == 1
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_review_backend_dedups_concurrent_probes_and_enforces_cooldown_after_failed_refresh():
    from wuwaterm_telegram.review_flow import run_review
    from wuwaterm_telegram.review_model import SEMANTIC_DONE, SEMANTIC_UNAVAILABLE

    now = [100.0]
    mode = ["empty"]  # "empty" -> "down" -> "ready"
    meta_calls = [0]

    class _DelayedAsyncTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                meta_calls[0] += 1
                if mode[0] == "down":
                    await asyncio.sleep(0.03)
                    return httpx.Response(
                        503, json={"error": {"code": "llm_unavailable"}}
                    )
                return httpx.Response(200, json=_meta_payload())
            if request.url.path == "/v1/capabilities":
                caps = [CAP_SEMANTIC_REVIEW] if mode[0] == "ready" else []
                return httpx.Response(
                    200,
                    json={"api_version": "v1", "capabilities": caps, "request_id": "c"},
                )
            if request.url.path == "/v1/reviews":
                return httpx.Response(
                    200,
                    json={
                        "request_id": "rev-1",
                        "source_revision": "a" * 64,
                        "target_revision": "b" * 64,
                        "rule_version": "review-v2",
                        "dictionary": {
                            "schema_version": "2",
                            "source_commit": "x",
                            "term_count": 1,
                        },
                        "coverage": {"evaluated": 1, "not_evaluated": 0, "rules": []},
                        "findings": [],
                        "truncated": False,
                    },
                )
            if request.url.path == "/v1/semantic-reviews":
                return httpx.Response(
                    200,
                    json={
                        "review_version": "semantic-review-v1",
                        "status": "complete",
                        "issues": [],
                        "dropped_unanchored": 0,
                        "omitted_issues": 0,
                        "truncated_reason": None,
                    },
                )
            raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            capability_retry_cooldown_seconds=15.0,
            transport=_DelayedAsyncTransport(),
            clock=lambda: now[0],
        )
        review_backend = HttpReviewBackend(backend)
        try:
            # 1. Initial probe caches empty capabilities at t=100.
            await backend.probe_capabilities()
            assert meta_calls[0] == 1
            assert review_backend.semantic_available() is False

            # 2. Empty cache expires at t=120 while Core /v1/meta is down (503).
            # Two concurrent /review calls must share one in-flight probe (meta_calls == 2, not 5).
            mode[0] = "down"
            now[0] = 120.0
            r1, r2 = await asyncio.gather(
                run_review(review_backend, "今汐登场", "Jinhsi appears", "en"),
                run_review(review_backend, "声骸更新", "Echo updated", "en"),
            )
            assert r1.semantic_state == SEMANTIC_UNAVAILABLE
            assert r2.semantic_state == SEMANTIC_UNAVAILABLE
            assert meta_calls[0] == 2

            # 3. Within 15s cooldown of failed refresh (t=125), no further /v1/meta probe fires.
            now[0] = 125.0
            r3 = await run_review(review_backend, "今汐登场", "Jinhsi appears", "en")
            assert r3.semantic_state == SEMANTIC_UNAVAILABLE
            assert meta_calls[0] == 2

            # 4. After cooldown elapses (t=136) and Core recovers, semantic review activates.
            mode[0] = "ready"
            now[0] = 136.0
            r4 = await run_review(review_backend, "今汐登场", "Jinhsi appears", "en")
            assert r4.semantic_state == SEMANTIC_DONE
            assert meta_calls[0] == 3
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_review_preserves_term_report_and_respects_cooldown_when_cached_semantic_expires_to_503():
    from wuwaterm_telegram.review_flow import run_review
    from wuwaterm_telegram.review_model import SEMANTIC_DONE, SEMANTIC_UNAVAILABLE

    now = [100.0]
    meta_down = [False]
    meta_calls = [0]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            meta_calls[0] += 1
            if meta_down[0]:
                return httpx.Response(
                    503, json={"error": {"code": "llm_unavailable"}}
                )
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [CAP_SEMANTIC_REVIEW],
                    "request_id": "cap-sem-on",
                },
            )
        if request.url.path == "/v1/reviews":
            return httpx.Response(
                200,
                json={
                    "request_id": "rev-term-ok",
                    "source_revision": "a" * 64,
                    "target_revision": "b" * 64,
                    "rule_version": "review-v2",
                    "dictionary": {
                        "schema_version": "2",
                        "source_commit": "x",
                        "term_count": 1,
                    },
                    "coverage": {"evaluated": 1, "not_evaluated": 0, "rules": []},
                    "findings": [
                        {
                            "id": "f-term-1",
                            "verdict": "verified_constraint",
                            "rule_id": "exact",
                            "source_span": {"start": 0, "end": 2, "text": "今汐"},
                            "target_span": {"start": 0, "end": 6, "text": "Jinhsi"},
                            "candidates": [],
                            "candidates_truncated": False,
                        }
                    ],
                    "truncated": False,
                },
            )
        if request.url.path == "/v1/semantic-reviews":
            return httpx.Response(
                200,
                json={
                    "review_version": "semantic-review-v1",
                    "status": "complete",
                    "issues": [],
                    "dropped_unanchored": 0,
                    "omitted_issues": 0,
                    "truncated_reason": None,
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            capability_ttl_seconds=60.0,
            capability_retry_cooldown_seconds=15.0,
            transport=httpx.MockTransport(handler),
            clock=lambda: now[0],
        )
        review_backend = HttpReviewBackend(backend)
        try:
            # 1. Cache semantic-review-v1 enabled at t=100.
            await backend.probe_capabilities()
            assert review_backend.semantic_available() is True
            assert meta_calls[0] == 1

            # 2. Advance past 60s TTL (t=170) and simulate /v1/meta returning 503.
            # Two /review runs in the same 15s cooldown window must trigger only 1 /v1/meta
            # probe total and both must deliver the dictionary term report cleanly.
            meta_down[0] = True
            meta_calls[0] = 0
            now[0] = 170.0
            r1 = await run_review(review_backend, "今汐登场", "Jinhsi appears", "en")
            assert r1.term_matches_verified == 1
            assert r1.term_track_error is None
            assert r1.semantic_state == SEMANTIC_UNAVAILABLE
            assert meta_calls[0] == 1

            now[0] = 175.0
            r2 = await run_review(review_backend, "今汐登场", "Jinhsi appears", "en")
            assert r2.term_matches_verified == 1
            assert r2.term_track_error is None
            assert r2.semantic_state == SEMANTIC_UNAVAILABLE
            assert meta_calls[0] == 1

            # 3. After cooldown elapses (t=186) and Core recovers, semantic review resumes.
            meta_down[0] = False
            now[0] = 186.0
            r3 = await run_review(review_backend, "今汐登场", "Jinhsi appears", "en")
            assert r3.term_matches_verified == 1
            assert r3.semantic_state == SEMANTIC_DONE
            assert meta_calls[0] == 2
        finally:
            await backend.aclose()

    asyncio.run(exercise())


# ---------------------------------------------------------------------------
# T1: OperationExecutionBudget, total deadline, cancellation & shared probes
# ---------------------------------------------------------------------------


def test_http_backend_three_segments_share_deadline_and_call_budget():
    from wuwaterm.application import OperationExecutionBudget

    now = [100.0]
    post_times: list[float] = []
    seen_headers: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(request.headers))
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [CAP_TRANSLATION_CONTEXT],
                    "request_id": "cap-b1",
                },
            )
        if request.url.path == "/v1/translations":
            post_times.append(now[0])
            # Segment 1 exhausts the 10s shared deadline on the controllable clock.
            now[0] += 10.0
            return httpx.Response(
                200,
                json={
                    "kind": "llm",
                    "text": f"seg-{len(post_times)}",
                    "direction": "en",
                    "dictionary_miss": False,
                    "request_id": f"tr-{len(post_times)}",
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    three_seg_text = "\n\n".join(["今汐技能测试段。" * 240 for _ in range(3)])
    assert len(three_seg_text) > 4000

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
            clock=lambda: now[0],
        )
        try:
            # 1. Shared deadline: segment 1 consumes all 10s -> segments 2 & 3 never sent.
            deadline_budget = OperationExecutionBudget(
                max_total_calls=5,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=10.0,
                clock=lambda: now[0],
            )
            outcome = await backend.translate_text(
                three_seg_text,
                to_chinese=False,
                execution_budget=deadline_budget,
            )
            assert outcome.failed is True
            assert outcome.error_code == "timeout"
            assert len(post_times) == 1
            assert deadline_budget.calls_used == 1
            # Never send X-Request-Id or local operation metadata to Core.
            assert all(
                "x-request-id" not in {k.lower() for k in hdrs}
                for hdrs in seen_headers
            )

            # 2. Call-count cap: fast-completing requests stop at max_total_calls=2.
            post_times.clear()
            now[0] = 200.0
            cap_budget = OperationExecutionBudget(
                max_total_calls=2,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=120.0,
                clock=lambda: now[0],
            )
            cap_outcome = await backend.translate_text(
                three_seg_text,
                to_chinese=False,
                execution_budget=cap_budget,
            )
            assert cap_outcome.failed is True
            assert cap_outcome.error_code == "operation_budget"
            assert len(post_times) == 2
            assert cap_budget.calls_used == 2
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_probe_time_counts_toward_budget_and_fast_fail_respects_call_cap():
    from wuwaterm_telegram.channel_operations import ChannelOperationBudget

    now = [100.0]
    tr_calls = [0]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            now[0] += 6.0  # Probe itself consumes all 5s of the budget!
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200, json={"api_version": "v1", "capabilities": [], "request_id": "c"}
            )
        if request.url.path == "/v1/translations":
            tr_calls[0] += 1
            return httpx.Response(503, json={"error": {"code": "llm_unavailable"}})
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
            clock=lambda: now[0],
        )
        try:
            # 1. Capability probe consumes the entire 5s post deadline -> 0 /v1/translations sent.
            probe_budget = ChannelOperationBudget(
                max_total_calls=3,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=5.0,
                clock=lambda: now[0],
            )
            outcome = await backend.translate_text(
                "今汐技能测试。",
                to_chinese=False,
                execution_budget=probe_budget,
            )
            assert outcome.failed is True
            assert outcome.error_code == "timeout"
            assert tr_calls[0] == 0
            assert probe_budget.calls_used == 0
            assert probe_budget.cancel_callback_count == 0

            # 2. Fast-failing requests still count toward max_total_calls and stop at cap.
            fast_budget = ChannelOperationBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
                clock=lambda: now[0],
            )
            first = await backend.translate_text(
                "今汐第一段。", to_chinese=False, execution_budget=fast_budget
            )
            assert first.failed is True and first.error_code == "upstream"
            assert tr_calls[0] == 1 and fast_budget.calls_used == 1
            second = await backend.translate_text(
                "今汐第二段。", to_chinese=False, execution_budget=fast_budget
            )
            assert second.failed is True and second.error_code == "operation_budget"
            assert tr_calls[0] == 1 and fast_budget.calls_used == 1
            assert fast_budget.cancel_callback_count == 0
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_does_not_double_count_outer_call_attempt_and_shares_fallback_budget():
    from wuwaterm.application import LLMTranslationError, OperationExecutionBudget

    tr_calls: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [CAP_PROTECTED_TRANSLATION],
                    "request_id": "cap-prot",
                },
            )
        if request.url.path == "/v1/translations":
            body = json.loads(request.content)
            tr_calls.append(body)
            if "protected_text" in body:
                # Trigger internal invalid_request -> plain fallback inside translate_protected_html.
                return httpx.Response(400, json={"error": {"code": "invalid_request"}})
            return httpx.Response(
                200,
                json={
                    "kind": "llm",
                    "text": "Plain fallback text.",
                    "direction": "en",
                    "dictionary_miss": False,
                    "request_id": "tr-plain",
                },
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            # 1. Outer call_attempt() already entered -> translate_text must NOT double-count.
            single_budget = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
            )
            with single_budget.call_attempt():
                outcome = await backend.translate_text(
                    "今汐来了。",
                    to_chinese=False,
                    execution_budget=single_budget,
                )
            assert outcome.failed is False
            assert single_budget.calls_used == 1

            # 2. Protected HTML + plain fallback share one budget: max_total_calls=1 blocks 2nd POST.
            tr_calls.clear()
            tight_budget = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
            )
            with pytest.raises(LLMTranslationError) as caught:
                await backend.translate_protected_html(
                    "<b>今汐</b>来了。",
                    to_chinese=False,
                    execution_budget=tight_budget,
                )
            assert caught.value.reason == "operation_budget"
            assert len(tr_calls) == 1
            assert tight_budget.calls_used == 1

            # 3. With max_total_calls=2, protected HTML falls back to plain and uses 2 calls total.
            tr_calls.clear()
            two_call_budget = OperationExecutionBudget(
                max_total_calls=2,
                max_corrective_calls=1,
                max_corrective_calls_per_segment=1,
            )
            html_out = await backend.translate_protected_html(
                "<b>今汐</b>来了。",
                to_chinese=False,
                execution_budget=two_call_budget,
            )
            assert html_out.text == "Plain fallback text."
            assert html_out.markup_used is False
            assert len(tr_calls) == 2
            assert two_call_budget.calls_used == 2
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_enforces_total_deadline_budget_cancel_and_outer_cancel_precedence():
    from wuwaterm.application import OperationExecutionBudget

    cleanup_finished = [0]
    started = asyncio.Event()

    class _BlockingTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                return httpx.Response(200, json=_meta_payload())
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200,
                    json={"api_version": "v1", "capabilities": [], "request_id": "c"},
                )
            if request.url.path == "/v1/translations":
                started.set()
                try:
                    await asyncio.sleep(30.0)
                finally:
                    cleanup_finished[0] += 1
                return httpx.Response(200, json={"kind": "llm", "text": "late", "direction": "en"})
            raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            timeout_seconds=30.0,
            transport=_BlockingTransport(),
        )
        try:
            await backend.probe_capabilities()

            # 1. Hard total deadline (0.04s) interrupts blocking transport even though httpx timeout=30s.
            started.clear()
            cleanup_finished[0] = 0
            short_budget = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=0.04,
            )
            outcome = await asyncio.wait_for(
                backend.translate_text(
                    "今汐来了。", to_chinese=False, execution_budget=short_budget
                ),
                timeout=1.0,
            )
            assert outcome.failed is True
            assert outcome.error_code == "timeout"
            assert cleanup_finished[0] == 1

            # 2. Budget cancellation immediately cancels in-flight httpx task and cleans up.
            started.clear()
            cleanup_finished[0] = 0
            cancel_budget = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
            )
            tr_task = asyncio.create_task(
                backend.translate_text(
                    "今汐来了。", to_chinese=False, execution_budget=cancel_budget
                )
            )
            await asyncio.wait_for(started.wait(), timeout=1.0)
            cancel_budget.cancel("superseded_by_edit")
            cancelled_outcome = await asyncio.wait_for(tr_task, timeout=1.0)
            assert cancelled_outcome.failed is True
            assert cancelled_outcome.error_code == "cancelled"
            assert cleanup_finished[0] == 1

            # 3. External cancellation propagates CancelledError (not budget cancel).
            started.clear()
            cleanup_finished[0] = 0
            ext_budget = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
            )
            ext_task = asyncio.create_task(
                backend.translate_text(
                    "今汐来了。", to_chinese=False, execution_budget=ext_budget
                )
            )
            await asyncio.wait_for(started.wait(), timeout=1.0)
            ext_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(ext_task, timeout=1.0)
            assert cleanup_finished[0] == 1
            assert ext_budget.is_cancelled is False

            # 4. Simultaneous budget cancel + external cancel: external CancelledError wins.
            started.clear()
            cleanup_finished[0] = 0
            both_budget = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
            )
            both_task = asyncio.create_task(
                backend.translate_text(
                    "今汐来了。", to_chinese=False, execution_budget=both_budget
                )
            )
            await asyncio.wait_for(started.wait(), timeout=1.0)
            both_budget.cancel("superseded_by_edit")
            both_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(both_task, timeout=1.0)
            assert cleanup_finished[0] == 1
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_shared_capability_probe_survives_single_waiter_cancellation():
    from wuwaterm.application import OperationExecutionBudget

    probe_started = asyncio.Event()
    release_probe = asyncio.Event()
    meta_calls = [0]

    class _SlowProbeTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                meta_calls[0] += 1
                probe_started.set()
                await release_probe.wait()
                return httpx.Response(200, json=_meta_payload())
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200,
                    json={
                        "api_version": "v1",
                        "capabilities": [CAP_TRANSLATION_CONTEXT],
                        "request_id": "cap-shared",
                    },
                )
            raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=_SlowProbeTransport(),
        )
        try:
            budget_1 = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
            )
            budget_2 = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
            )
            waiter_1 = asyncio.create_task(
                backend.probe_capabilities(execution_budget=budget_1)
            )
            await asyncio.wait_for(probe_started.wait(), timeout=1.0)
            waiter_2 = asyncio.create_task(
                backend.probe_capabilities(execution_budget=budget_2)
            )
            await asyncio.sleep(0)

            # Cancel waiter 1 via its budget; shared probe must keep running for waiter 2.
            budget_1.cancel("superseded_by_edit")
            with pytest.raises(CoreBackendError) as caught:
                await asyncio.wait_for(waiter_1, timeout=1.0)
            assert caught.value.code == "cancelled"
            assert not waiter_2.done()

            release_probe.set()
            meta = await asyncio.wait_for(waiter_2, timeout=1.0)
            assert CAP_TRANSLATION_CONTEXT in meta.capabilities
            assert meta_calls[0] == 1
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_semantic_review_enforces_execution_budget():
    from wuwaterm.application import OperationExecutionBudget

    sem_calls = [0]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [CAP_SEMANTIC_REVIEW],
                    "request_id": "cap-sem",
                },
            )
        if request.url.path == "/v1/semantic-reviews":
            sem_calls[0] += 1
            return httpx.Response(200, json={"status": "complete", "issues": []})
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            transport=httpx.MockTransport(handler),
        )
        try:
            await backend.probe_capabilities()

            # 1. Exhausted call budget -> llm_budget_exhausted with 0 HTTP calls.
            exhausted = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
            )
            with exhausted.call_attempt():
                pass
            with pytest.raises(ReviewBackendError) as caught_budget:
                await backend.semantic_review(
                    "今汐来了。",
                    "Jinhsi arrived.",
                    direction="en",
                    explain_language="zh",
                    context_before=None,
                    execution_budget=exhausted,
                )
            assert caught_budget.value.code == "llm_budget_exhausted"
            assert sem_calls[0] == 0

            # 2. Cancelled budget -> aborted with 0 HTTP calls.
            cancelled = OperationExecutionBudget(
                max_total_calls=2,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
            )
            cancelled.cancel("aborted")
            with pytest.raises(ReviewBackendError) as caught_abort:
                await backend.semantic_review(
                    "今汐来了。",
                    "Jinhsi arrived.",
                    direction="en",
                    explain_language="zh",
                    context_before=None,
                    execution_budget=cancelled,
                )
            assert caught_abort.value.code == "aborted"
            assert sem_calls[0] == 0

            # 3. Expired budget -> timeout with 0 HTTP calls.
            now = [10.0]
            expired = OperationExecutionBudget(
                max_total_calls=2,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=5.0,
                clock=lambda: now[0],
            )
            now[0] = 20.0
            with pytest.raises(ReviewBackendError) as caught_timeout:
                await backend.semantic_review(
                    "今汐来了。",
                    "Jinhsi arrived.",
                    direction="en",
                    explain_language="zh",
                    context_before=None,
                    execution_budget=expired,
                )
            assert caught_timeout.value.code == "timeout"
            assert sem_calls[0] == 0

            # 4. Normal call increments calls_used once and stops on 2nd call when cap=1.
            one_call = OperationExecutionBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
            )
            data = await backend.semantic_review(
                "今汐来了。",
                "Jinhsi arrived.",
                direction="en",
                explain_language="zh",
                context_before=None,
                execution_budget=one_call,
            )
            assert data["status"] == "complete"
            assert one_call.calls_used == 1
            assert sem_calls[0] == 1
            with pytest.raises(ReviewBackendError) as caught_second:
                await backend.semantic_review(
                    "今汐来了。",
                    "Jinhsi arrived.",
                    direction="en",
                    explain_language="zh",
                    context_before=None,
                    execution_budget=one_call,
                )
            assert caught_second.value.code == "llm_budget_exhausted"
            assert sem_calls[0] == 1
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_single_waiter_probe_timeout_cancels_and_cleans_inflight_probe():
    from wuwaterm_telegram.channel_operations import ChannelOperationBudget

    probe_started = asyncio.Event()
    probe_cancelled = asyncio.Event()
    hang_probe = [True]
    meta_calls = [0]

    class _ToggleProbeTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                meta_calls[0] += 1
                if hang_probe[0]:
                    probe_started.set()
                    try:
                        await asyncio.sleep(30.0)
                    except asyncio.CancelledError:
                        probe_cancelled.set()
                        raise
                return httpx.Response(200, json=_meta_payload())
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200,
                    json={
                        "api_version": "v1",
                        "capabilities": [],
                        "request_id": "cap-ok",
                    },
                )
            if request.url.path == "/v1/translations":
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": "Recovered translation.",
                        "direction": "en",
                        "dictionary_miss": False,
                        "request_id": "tr-ok",
                    },
                )
            raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            timeout_seconds=30.0,
            capability_retry_cooldown_seconds=60.0,
            transport=_ToggleProbeTransport(),
        )
        try:
            short_budget = ChannelOperationBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=0.05,
            )
            tr_task = asyncio.create_task(
                backend.translate_text(
                    "今汐来了。",
                    to_chinese=False,
                    execution_budget=short_budget,
                )
            )
            await asyncio.wait_for(probe_started.wait(), timeout=1.0)
            captured_probe = backend._inflight_probe
            assert captured_probe is not None

            outcome = await asyncio.wait_for(tr_task, timeout=1.0)
            assert outcome.failed is True
            assert outcome.error_code == "timeout"
            assert probe_cancelled.is_set()
            assert captured_probe.done() and captured_probe.cancelled()
            assert backend._inflight_probe is None
            assert backend._inflight_probe_waiters == {}
            assert short_budget.cancel_callback_count == 0

            # Subsequent healthy request must NOT be blocked by a poisoned cooldown or zombie probe.
            hang_probe[0] = False
            ok_budget = ChannelOperationBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=5.0,
            )
            ok_outcome = await asyncio.wait_for(
                backend.translate_text(
                    "今汐来了。",
                    to_chinese=False,
                    execution_budget=ok_budget,
                ),
                timeout=1.0,
            )
            assert ok_outcome.failed is False
            assert ok_outcome.text == "Recovered translation."
            assert meta_calls[0] == 2
        finally:
            await backend.aclose()

    asyncio.run(exercise())


def test_http_backend_shared_probe_cancels_when_last_waiter_leaves_and_bounds_probe_timeout():
    from wuwaterm_telegram.channel_operations import ChannelOperationBudget

    probe_started = asyncio.Event()
    probe_cancelled = asyncio.Event()

    class _HangingProbeTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                probe_started.set()
                try:
                    await asyncio.sleep(30.0)
                except asyncio.CancelledError:
                    probe_cancelled.set()
                    raise
            raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        # 1. Two waiters share one probe: cancelling waiter 1 keeps probe alive;
        #    cancelling waiter 2 (last waiter) immediately cancels and cleans probe.
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            timeout_seconds=30.0,
            transport=_HangingProbeTransport(),
        )
        try:
            b1 = ChannelOperationBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
            )
            b2 = ChannelOperationBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
            )
            w1 = asyncio.create_task(
                backend.probe_capabilities(execution_budget=b1)
            )
            await asyncio.wait_for(probe_started.wait(), timeout=1.0)
            w2 = asyncio.create_task(
                backend.probe_capabilities(execution_budget=b2)
            )
            await asyncio.sleep(0)
            shared_task = backend._inflight_probe
            assert shared_task is not None

            b1.cancel("superseded_by_edit")
            with pytest.raises(CoreBackendError) as err1:
                await asyncio.wait_for(w1, timeout=1.0)
            assert err1.value.code == "cancelled"
            assert not shared_task.done()
            assert not probe_cancelled.is_set()

            b2.cancel("superseded_by_edit")
            with pytest.raises(CoreBackendError) as err2:
                await asyncio.wait_for(w2, timeout=1.0)
            assert err2.value.code == "cancelled"
            assert probe_cancelled.is_set()
            assert shared_task.done() and shared_task.cancelled()
            assert backend._inflight_probe is None
            assert backend._inflight_probe_waiters == {}
        finally:
            await backend.aclose()

        # 2. Independent bounded timeout on _run_probe_once (even with budget=None).
        probe_started.clear()
        probe_cancelled.clear()
        short_backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            timeout_seconds=0.05,
            transport=_HangingProbeTransport(),
        )
        try:
            with pytest.raises(CoreBackendError) as err_timeout:
                await asyncio.wait_for(
                    short_backend.probe_capabilities(), timeout=1.0
                )
            assert err_timeout.value.code == "timeout"
            assert probe_cancelled.is_set()
            assert short_backend._inflight_probe is None
            assert short_backend._inflight_probe_waiters == {}
        finally:
            await short_backend.aclose()

    asyncio.run(exercise())


def test_http_backend_cancelled_probe_cleanup_does_not_clobber_newer_probe_timestamp():
    from wuwaterm_telegram.channel_operations import ChannelOperationBudget

    now = [100.0]
    old_started = asyncio.Event()
    old_in_cleanup = asyncio.Event()
    allow_old_cleanup = asyncio.Event()
    meta_calls = [0]

    class _OverlappingProbeTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                meta_calls[0] += 1
                if meta_calls[0] == 1:
                    old_started.set()
                    try:
                        await asyncio.sleep(30.0)
                    finally:
                        old_in_cleanup.set()
                        await allow_old_cleanup.wait()
                return httpx.Response(503, json={"error": {"code": "llm_unavailable"}})
            raise AssertionError(f"unexpected request: {request.url}")

    async def exercise() -> None:
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000",
            timeout_seconds=30.0,
            capability_retry_cooldown_seconds=60.0,
            transport=_OverlappingProbeTransport(),
            clock=lambda: now[0],
        )
        try:
            old_budget = ChannelOperationBudget(
                max_total_calls=1,
                max_corrective_calls=0,
                max_corrective_calls_per_segment=0,
                timeout_seconds=30.0,
                clock=lambda: now[0],
            )
            old_waiter = asyncio.create_task(
                backend.probe_capabilities(execution_budget=old_budget)
            )
            await asyncio.wait_for(old_started.wait(), timeout=1.0)
            assert backend._last_probe_attempt_at == 100.0

            # Cancel old waiter; old probe enters cleanup and pauses while draining.
            old_budget.cancel("superseded_by_edit")
            await asyncio.wait_for(old_in_cleanup.wait(), timeout=1.0)

            # While old probe is still unwinding, a newer probe starts and finishes.
            now[0] = 200.0
            with pytest.raises(CoreBackendError) as newer_err:
                await asyncio.wait_for(backend.probe_capabilities(), timeout=1.0)
            assert newer_err.value.code == "llm_unavailable"
            assert backend._last_probe_attempt_at == 200.0

            # Release old probe cleanup; rollback must NOT overwrite newer probe timestamp.
            allow_old_cleanup.set()
            with pytest.raises(CoreBackendError) as old_err:
                await asyncio.wait_for(old_waiter, timeout=1.0)
            assert old_err.value.code == "cancelled"
            assert backend._last_probe_attempt_at == 200.0

            # Cooldown remains intact for subsequent ensure_capabilities_fresh calls.
            now[0] = 205.0
            assert await backend.ensure_capabilities_fresh() is None
            assert meta_calls[0] == 2
        finally:
            allow_old_cleanup.set()
            await backend.aclose()

    asyncio.run(exercise())


# --- term, localized term and knowledge lookup surfaces ----------------------


def test_http_localized_term_lookup_sends_typed_language_and_candidates_mode():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        assert request.url.path == "/v1/terms/localized"
        return httpx.Response(
            200,
            json={
                "query": "Echo",
                "source_lang": "en",
                "matches": [
                    {
                        "zh": "声骸",
                        "en": "Echo",
                        "ja": "音骸",
                        "ko": "성해",
                        "category": "term",
                        "match_kind": "exact",
                    },
                    {
                        "zh": "残响",
                        "en": "Echoing",
                        "ja": None,
                        "ko": None,
                        "category": "term",
                        "match_kind": "prefix",
                    },
                ],
                "request_id": "req-loc-1",
            },
        )

    async def exercise():
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000", transport=httpx.MockTransport(handler)
        )
        try:
            return await backend.lookup_localized_terms(" Echo ", source_lang="en")
        finally:
            await backend.aclose()

    terms = asyncio.run(exercise())

    params = seen[0].url.params
    assert params["q"] == "Echo"
    assert params["source_lang"] == "en"
    assert params["match"] == "candidates"
    assert params["limit"] == "5"
    assert terms[0] == CoreLocalizedTerm(
        zh="声骸", en="Echo", ja="音骸", ko="성해", category="term", match_kind="exact"
    )
    assert terms[1].ja is None and terms[1].match_kind == "prefix"


def test_http_localized_term_lookup_is_empty_when_unavailable_or_unknown():
    codes = iter(
        [
            httpx.Response(503, json={"error": {"code": "localized_terms_unavailable"}}),
            httpx.Response(404, json={"error": {"code": "not_found"}}),
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/terms/localized"
        return next(codes)

    async def exercise():
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000", transport=httpx.MockTransport(handler)
        )
        try:
            first = await backend.lookup_localized_terms("Echo", source_lang="en")
            second = await backend.lookup_localized_terms("Echo", source_lang="en")
        finally:
            await backend.aclose()
        return first, second

    first, second = asyncio.run(exercise())
    # Neither "no localization table" nor "old Core without the route" is an
    # error: zh/en term lookup still answers.
    assert first == [] and second == []


def test_http_knowledge_query_maps_hits_and_reports_unavailable():
    responses = iter(
        [
            httpx.Response(
                200,
                json={
                    "request_id": "req-kb-1",
                    "knowledge_revision": "a" * 64,
                    "mode_used": "lexical",
                    "source_provenance": {
                        "source_profile": None,
                        "source_commit": None,
                        "source_game_version": None,
                        "source_resource_version": None,
                        "source_changelist": None,
                        "terms_db_revision": "b" * 64,
                    },
                    "hits": [
                        {
                            "entity_id": "e1",
                            "source_surface": "声骸",
                            "zh": "声骸",
                            "en": "Echo",
                            "entity_type": "mechanic",
                            "trust_tier": "official",
                            "retrieval_channel": "lexical_alias",
                            "score": 12.5,
                            "context_gloss": "Equippable echo.",
                            "source_file": "data/echoes.json",
                            "source_id": "s1",
                            "match_reason": {
                                "primary_channel": "lexical_alias",
                                "channels": ["lexical_alias"],
                                "evidence_kind": "surface",
                                "matched_spans": [{"start": 0, "end": 2}],
                                "graph_boosted": False,
                                "anchor_entity_ids": [],
                            },
                            "contexts": [
                                {
                                    "context_kind": "lore",
                                    "source_file": "data/echoes.json",
                                    "text_key": "k1",
                                    "zh_text": "装备声骸",
                                    "en_text": "Equip echoes",
                                    "truncated": False,
                                }
                            ],
                            "relations": [
                                {
                                    "relation_type": "equips",
                                    "direction": "outgoing",
                                    "related_entity_id": "e2",
                                    "related_zh": "今汐",
                                    "related_en": "Jinhsi",
                                    "source_file": "data/echoes.json",
                                    "evidence_key": "ev1",
                                }
                            ],
                            "lock_eligible": False,
                        }
                    ],
                    "abstained": False,
                    "decision_reason": "matched",
                },
            ),
            httpx.Response(404, json={"error": {"code": "not_found"}}),
            httpx.Response(503, json={"error": {"code": "knowledge_unavailable"}}),
        ]
    )
    bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/knowledge/query"
        assert request.method == "POST"
        bodies.append(json.loads(request.content))
        return next(responses)

    async def exercise():
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000", transport=httpx.MockTransport(handler)
        )
        try:
            matched = await backend.query_knowledge("声骸", top_k=3)
            old_core = await backend.query_knowledge("声骸", top_k=3)
            no_kb = await backend.query_knowledge("声骸", top_k=3)
        finally:
            await backend.aclose()
        return matched, old_core, no_kb

    matched, old_core, no_kb = asyncio.run(exercise())

    assert bodies[0] == {"query": "声骸", "top_k": 3, "mode": "lexical"}
    assert matched.available is True and matched.abstained is False
    hit = matched.hits[0]
    assert (hit.zh, hit.en, hit.entity_type) == ("声骸", "Echo", "mechanic")
    assert hit.contexts[0].zh == "装备声骸"
    assert hit.relations[0].zh == "今汐" and hit.relations[0].direction == "outgoing"
    # An old Core (no route) and a Core without a knowledge DB are both
    # "unavailable", never an empty "not found".
    assert old_core.available is False and old_core.hits == ()
    assert no_kb.available is False and no_kb.hits == ()


def test_local_backend_term_lookup_and_knowledge_availability(sample_db):
    async def exercise():
        service = TermService(sample_db)
        translator = SentenceTranslator(sample_db)
        backend = LocalCoreBackend(service, translator)
        try:
            terms = await backend.lookup_terms("Echo")
            localized = await backend.lookup_localized_terms("Echo", source_lang="en")
            knowledge = await backend.query_knowledge("声骸")
        finally:
            await backend.aclose()
        return terms, localized, knowledge

    terms, localized, knowledge = asyncio.run(exercise())

    assert any(item.zh == "声骸" and item.reason == "exact" for item in terms)
    # The fixture dictionary carries no localization table: an empty answer,
    # not a raised error, so the zh/en result still reaches the user.
    assert localized == []
    # No companion knowledge.db was configured for this embedded backend.
    assert knowledge.available is False


# --- knowledge-inspect-v1 (POST /v1/knowledge/inspect) ---


def _inspect_wire_payload() -> dict:
    return {
        "request_id": "req-inspect-1",
        "surface": "声骸",
        "provenance": "official_confirmed",
        "provenance_reason": "Exact match in official terms dictionary.",
        "knowledge_status": "available",
        "knowledge_revision": "a" * 64,
        "official": {
            "zh": "声骸",
            "en": "Echo",
            "ja": "音骸",
            "ko": "성해",
            "category": "term",
            "dictionary": {
                "revision": "b" * 64,
                "schema_version": "3",
                "source_commit": None,
                "source_game_version": "3.7",
            },
        },
        "dossiers": [
            {
                "card_id": "c1",
                "entity_id": "e1",
                "entity_type": "monster",
                "field_role": "name",
                "zh": "声骸",
                "zh_hant": "聲骸",
                "en": "Echo",
                "pronoun": "",
                "summary": "残留于世界的战斗记忆。",
                "relations": [
                    {
                        "relation_type": "belongs_to",
                        "target": "e2",
                        "label_zh": "溯回",
                        "label_en": "Remnant",
                    }
                ],
            }
        ],
        "senses": [
            {
                "surface": "声骸",
                "en_norm": "Echo",
                "field_role": "name",
                "key_family": "k",
                "occurrence_count": 12,
                "is_multi_translation": True,
                "is_multi_role": False,
            }
        ],
        "phrases": [
            {
                "phrase_zh": "声骸强化",
                "phrase_en": "Echo Enhancement",
                "support": 3,
                "dice": 0.5,
                "pmi": 2.0,
            }
        ],
        "relations": [
            {
                "relation_type": "member_of",
                "direction": "outgoing",
                "related_entity_id": "e3",
                "related_zh": "瑝珑",
                "related_en": "Huanglong",
                "source_file": "f.json",
            }
        ],
        "examples": [
            {
                "text_key": "t1",
                "zh": "这片声骸很强。",
                "en": "This Echo is strong.",
                "match_kind": "exact",
                "dialogue": None,
            }
        ],
        "examples_available": True,
        "truncated": False,
        "truncated_reason": None,
    }


def _inspect_semantic_sample() -> dict:
    """One minimal payload with a value in every field the adapter maps."""
    return {
        "provenance": "retrieval_candidate",
        "knowledge_status": "corpus_free",
        "official": {
            "zh": "今汐",
            "en": "Jinhsi",
            "ja": "今汐",
            "ko": None,
            "category": "resonator",
        },
        "dossiers": [
            {
                "entity_type": "resonator",
                "field_role": "name",
                "zh": "今汐",
                "en": "Jinhsi",
                "summary": "今州的令尹。",
                "relations": [
                    {
                        "relation_type": "member_of",
                        "target": "e2",
                        "label_zh": "瑝珑",
                        "label_en": "Huanglong",
                    }
                ],
            }
        ],
        "senses": [
            {
                "surface": "今汐",
                "en_norm": "Jinhsi",
                "field_role": "name",
                "occurrence_count": 7,
                "is_multi_translation": True,
                "is_multi_role": False,
            }
        ],
        "phrases": [
            {"phrase_zh": "今汐的剑", "phrase_en": "Jinhsi's blade", "support": 2}
        ],
        "relations": [
            {
                "relation_type": "member_of",
                "direction": "outgoing",
                "related_zh": "瑝珑",
                "related_en": "Huanglong",
            }
        ],
        "examples": [{"zh": "今汐来了。", "en": "Jinhsi arrived."}],
        "examples_available": True,
        "truncated": True,
    }


def _as_namespace(value):
    """The same sample as Core dataclass-shaped objects, not dicts."""
    from types import SimpleNamespace

    if isinstance(value, dict):
        return SimpleNamespace(
            **{key: _as_namespace(item) for key, item in value.items()}
        )
    if isinstance(value, list):
        return tuple(_as_namespace(item) for item in value)
    return value


def _inspect_http_backend(payload: dict) -> HttpCoreBackend:
    """An HTTP backend whose inspect route answers with ``payload``."""
    from wuwaterm_telegram.core_backend import CAP_KNOWLEDGE_INSPECT

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [CAP_KNOWLEDGE_INSPECT],
                    "request_id": "r",
                },
            )
        assert request.url.path == "/v1/knowledge/inspect"
        return httpx.Response(200, json=payload)

    return HttpCoreBackend(
        "http://127.0.0.1:8000", transport=httpx.MockTransport(handler)
    )


def test_http_inspect_negotiates_capability_maps_the_body_and_falls_back_on_404():
    from wuwaterm_telegram.core_backend import CAP_KNOWLEDGE_INSPECT

    responses = iter(
        [
            httpx.Response(200, json=_inspect_wire_payload()),
            httpx.Response(404, json={"error": {"code": "not_found"}}),
        ]
    )
    bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={
                    "api_version": "v1",
                    "capabilities": [CAP_KNOWLEDGE_INSPECT],
                    "request_id": "req-cap-inspect",
                },
            )
        assert request.url.path == "/v1/knowledge/inspect"
        assert request.method == "POST"
        bodies.append(json.loads(request.content))
        return next(responses)

    async def exercise():
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000", transport=httpx.MockTransport(handler)
        )
        try:
            matched = await backend.inspect_knowledge("声骸", limit=2)
            old_core = await backend.inspect_knowledge("声骸", limit=2)
        finally:
            await backend.aclose()
        return matched, old_core

    matched, old_core = asyncio.run(exercise())

    assert bodies[0] == {"surface": "声骸", "include_examples": True, "limit": 2}
    assert matched is not None
    assert matched.provenance == "official_confirmed"
    assert matched.knowledge_status == "available"
    assert matched.official is not None
    assert (matched.official.zh, matched.official.en) == ("声骸", "Echo")
    assert matched.official.ja == "音骸" and matched.official.ko == "성해"
    assert matched.dossiers[0].summary == "残留于世界的战斗记忆。"
    assert matched.dossiers[0].relations[0].label_zh == "溯回"
    assert matched.senses[0].occurrence_count == 12
    assert matched.phrases[0].phrase_en == "Echo Enhancement"
    assert matched.relations[0].related_zh == "瑝珑"
    assert matched.examples[0].zh == "这片声骸很强。"
    assert matched.examples_available is True
    assert matched.truncated is False
    # An old Core without the route is a fallback, not an empty answer.
    assert old_core is None


def test_http_inspect_without_the_capability_never_posts():
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json=_meta_payload())
        if request.url.path == "/v1/capabilities":
            return httpx.Response(
                200,
                json={"api_version": "v1", "capabilities": [], "request_id": "r"},
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async def exercise():
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000", transport=httpx.MockTransport(handler)
        )
        try:
            return await backend.inspect_knowledge("声骸")
        finally:
            await backend.aclose()

    assert asyncio.run(exercise()) is None
    assert "/v1/knowledge/inspect" not in paths


def test_local_inspect_uses_the_core_module_when_present(monkeypatch, sample_db):
    from wuwaterm_telegram import core_backend

    calls: list[tuple] = []

    def fake_inspect(service, knowledge, surface, **kwargs):
        calls.append((surface, kwargs))
        return _as_namespace(_inspect_semantic_sample())

    monkeypatch.setattr(core_backend, "_local_knowledge_inspect", lambda: fake_inspect)

    async def exercise():
        service = TermService(sample_db)
        translator = SentenceTranslator(sample_db)
        backend = LocalCoreBackend(service, translator)
        try:
            return await backend.inspect_knowledge("今汐", include_examples=False)
        finally:
            await backend.aclose()

    result = asyncio.run(exercise())

    assert result is not None
    assert result.provenance == "retrieval_candidate"
    assert result.knowledge_status == "corpus_free"
    assert result.dossiers[0].relations[0].label_en == "Huanglong"
    assert result.senses[0].occurrence_count == 7
    assert result.truncated is True
    assert calls[0][0] == "今汐"
    assert calls[0][1]["include_examples"] is False


def test_http_inspect_maps_the_same_sample_as_the_local_module(monkeypatch, sample_db):
    from wuwaterm_telegram import core_backend

    monkeypatch.setattr(
        core_backend,
        "_local_knowledge_inspect",
        lambda: lambda *args, **kwargs: _as_namespace(_inspect_semantic_sample()),
    )

    async def exercise():
        service = TermService(sample_db)
        translator = SentenceTranslator(sample_db)
        local = LocalCoreBackend(service, translator)
        remote = _inspect_http_backend(_inspect_semantic_sample())
        try:
            return (
                await local.inspect_knowledge("今汐"),
                await remote.inspect_knowledge("今汐"),
            )
        finally:
            await local.aclose()
            await remote.aclose()

    local_result, http_result = asyncio.run(exercise())

    assert local_result is not None
    assert local_result == http_result
    assert http_result.official is not None and http_result.official.en == "Jinhsi"
    assert http_result.examples[0].zh == "今汐来了。"


@pytest.mark.parametrize(
    "mutation",
    [
        {"provenance": {"not": "a string"}},
        {"knowledge_status": ["available"]},
        {"examples_available": "false"},
        {"truncated": 0},
        {"official": "not-an-object"},
        {"dossiers": "not-a-list"},
        {"phrases": ["not-an-object"]},
        {"senses": [{"occurrence_count": "7"}]},
        {"senses": [{"is_multi_translation": 1}]},
        {"dossiers": [{"relations": ["not-an-object"]}]},
    ],
)
def test_http_inspect_rejects_a_malformed_field_instead_of_coercing_it(mutation):
    backend = _inspect_http_backend({**_inspect_semantic_sample(), **mutation})

    async def exercise():
        try:
            await backend.inspect_knowledge("今汐")
        finally:
            await backend.aclose()

    with pytest.raises(CoreBackendError) as caught:
        asyncio.run(exercise())
    assert caught.value.code == "invalid_response"


def test_local_inspect_falls_back_when_core_lacks_the_module(monkeypatch, sample_db):
    from wuwaterm_telegram import core_backend

    monkeypatch.setattr(core_backend, "_local_knowledge_inspect", lambda: None)

    async def exercise():
        service = TermService(sample_db)
        translator = SentenceTranslator(sample_db)
        backend = LocalCoreBackend(service, translator)
        try:
            return await backend.inspect_knowledge("声骸")
        finally:
            await backend.aclose()

    # A Core without wuwaterm.knowledge_inspect keeps the dictionary lookup
    # unchanged instead of failing.
    assert asyncio.run(exercise()) is None


def test_extract_error_code_allowlists_known_codes_and_sanitizes_unknown():
    from wuwaterm_telegram.core_backend import _extract_error_code

    # Known Core contract codes and fixed standard codes pass through unchanged.
    for code in (
        "unauthorized",
        "forbidden",
        "rate_limited",
        "payload_too_large",
        "invalid_request",
        "input_too_long",
        "llm_unavailable",
        "llm_budget_exhausted",
        "knowledge_unavailable",
        "localized_terms_unavailable",
        "internal",
        "not_found",
        "method_not_allowed",
        "conflict",
        "upstream_rate_limited",
        "dictionary_unavailable",
        "service_unavailable",
        "timeout",
    ):
        nested = httpx.Response(400, json={"error": {"code": code}})
        top_level = httpx.Response(400, json={"code": code})
        assert _extract_error_code(nested) == code
        assert _extract_error_code(top_level) == code

    # Arbitrary or sensitive upstream error codes fall back to status-based codes.
    status_fallbacks = (
        (401, "unauthorized"),
        (403, "forbidden"),
        (429, "rate_limited"),
        (422, "input_too_long"),
        (500, "llm_unavailable"),
        (503, "llm_unavailable"),
        (400, "invalid_request"),
        (404, "invalid_request"),
    )
    for status, expected in status_fallbacks:
        for body in (
            {"error": {"code": "secret/path/user input"}},
            {"code": "https://internal.example/?token=placeholder"},
            {"error": {"code": ""}},
            {"error": {"code": "secret/path"}, "code": "unauthorized"},
        ):
            assert _extract_error_code(httpx.Response(status, json=body)) == expected
        assert _extract_error_code(httpx.Response(status, text="not json")) == expected


def test_http_backend_error_does_not_propagate_unlisted_upstream_code():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            502,
            json={"error": {"code": "secret/path/user input"}},
        )

    async def exercise():
        backend = HttpCoreBackend(
            "http://127.0.0.1:8000", transport=httpx.MockTransport(handler)
        )
        try:
            with pytest.raises(CoreBackendError) as caught:
                await backend.query_knowledge("声骸")
            return caught.value
        finally:
            await backend.aclose()

    exc = asyncio.run(exercise())
    assert exc.code == "llm_unavailable"
    assert "secret" not in str(exc)

@pytest.mark.parametrize("html", [None, "<b>今汐装备了声骸</b>"])
def test_http_interactive_dictionary_substitution_and_quota_notice(html):
    from wuwaterm.sentence import BUDGET_EXHAUSTED_NOTICE
    from wuwaterm_telegram.bot import TranslationRequest, _http_translation_reply

    def handler(request):
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json={**_meta_payload(), "llm_configured": False})
        if request.url.path == "/v1/capabilities":
            return httpx.Response(200, json={"capabilities": [
                CAP_DICTIONARY_FALLBACK, CAP_PROTECTED_TRANSLATION,
            ]})
        if request.url.path == "/v1/terms":
            return httpx.Response(200, json={"matches": []})
        body = json.loads(request.content)
        assert body["fallback"] == "dictionary" and "protected_text" not in body
        if body["text"] == "今汐装备了声骸":
            return httpx.Response(200, json={"kind": "dictionary_fallback", "text": "Jinhsi装备了Echo"})
        return httpx.Response(503, json={"error": {"code": "llm_budget_exhausted"}})

    async def exercise():
        backend = HttpCoreBackend("https://core.invalid", transport=httpx.MockTransport(handler))
        try:
            reply = await _http_translation_reply(backend, TranslationRequest("今汐装备了声骸", html))
            assert reply.text == "Jinhsi装备了Echo" and reply.parse_mode is None
            failure = await _http_translation_reply(backend, TranslationRequest("其他"))
            assert failure.text == BUDGET_EXHAUSTED_NOTICE
        finally:
            await backend.aclose()

    asyncio.run(exercise())
