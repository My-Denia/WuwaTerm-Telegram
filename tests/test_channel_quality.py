"""Synthetic-fixture test for the channel-quality preview parser."""
from __future__ import annotations
import sys
from collections import Counter
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from channel_quality import _page_progress, parse_posts_html  # noqa: E402

HTML = """
<div class="tgme_widget_message" data-post="example/102">
  <div class="tgme_widget_message_text">first line<br>second &amp; more<p>new paragraph</p></div>
  <time datetime="2026-01-02T03:04:05+00:00"></time>
</div>
<div class="tgme_widget_message" data-post="example/101">
  <div class="tgme_widget_message_text">   </div>
  <time datetime="2026-01-01T00:00:00+00:00"></time>
</div>
<div class="tgme_widget_message" data-post="example/100">
  <div class="tgme_widget_message_text">plain <a href="https://example.invalid/x">link text</a> tail</div>
</div>
"""

def test_parse_posts_html_skips_empty_and_keeps_line_breaks():
    posts = parse_posts_html(HTML)
    assert [post["post_id"] for post in posts] == [102, 100]
    assert posts[0]["post_date"] == "2026-01-02T03:04:05+00:00"
    assert posts[0]["text"] == "first line\nsecond & more\nnew paragraph"
    assert posts[1]["text"] == "plain link text tail"
    # Pinned id 5 repeats across pages; the cursor must exclude it.
    known: set[int] = set()
    counts: Counter[int] = Counter()
    _page_progress([5, 50, 51, 52], known, counts)
    fresh, cursor = _page_progress([5, 40, 41, 42], known, counts)
    assert fresh == [40, 41, 42]
    assert cursor == 40
