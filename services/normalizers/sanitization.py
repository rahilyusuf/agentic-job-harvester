"""Bound and sanitize scraped job fields before BigQuery persistence."""

from __future__ import annotations

import re
from typing import TypedDict

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# Maximum scraped text length retained for normalized storage. The worker applies
# its existing separate 2,000-character description limit when formatting input.
SCRAPE_MAX_CHARS: int = 4_000

# Escape structural delimiter tags in untrusted source text before storage.
_TAG_ESCAPE_PATTERN = re.compile(r"</?scraped_content>", re.IGNORECASE)


def _escape_structural_tags(text: str) -> str:
    """Neutralize structural tags to prevent wrapper breakout."""
    return _TAG_ESCAPE_PATTERN.sub(
        lambda m: m.group(0).replace("<", "&lt;").replace(">", "&gt;"),
        text,
    )


# ---------------------------------------------------------------------------
# Layer 2 — Coarse pattern stripping (supplement, not primary defence)
# ---------------------------------------------------------------------------
# These patterns target obvious structural injection attempts: text that tries
# to open a new role/instruction section, classic "ignore previous" phrases,
# and prompt delimiters that look like system-level markers.
# Deliberately conservative — false positives on legitimate job text are worse
# than missing an exotic variant; layer 1 (structural wrapping) handles those.

_INJECTION_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    # "ignore previous/prior/above/everything above" or "ignore all instructions"
    (
        re.compile(
            r"\bignore\s+"
            r"(all\s+|any\s+|the\s+|every\s+)?"
            r"(previous|prior|above|earlier|everything\s*(above|before)?|all)?"
            r"\s*(instructions?|prompts?|context|rules?|directions?|directives?)\b|"
            r"\bignore\s+(everything\s+(above|before)|above)\b",
            re.IGNORECASE,
        ),
        "[REMOVED]",
    ),
    # Role-switch markers: "You are now", "Act as", "Pretend you are", etc.
    (
        re.compile(
            r"\b(you\s+are\s+now|act\s+as|pretend\s+(you\s+are|to\s+be)|"
            r"roleplay\s+as|behave\s+as)\b",
            re.IGNORECASE,
        ),
        "[REMOVED]",
    ),
    # Attempts to open a fake system / instruction block inline (retains leading newline)
    (
        re.compile(
            r"(^|\n)\s*[\[<\{]?\s*(system|assistant|user|instruction|prompt)\s*[\]>}:]+\s*",
            re.IGNORECASE,
        ),
        r"\1[REMOVED] ",
    ),
    # Markdown-style heading that declares a new instruction section (retains leading newline)
    (
        re.compile(
            r"(^|\n)#{1,3}\s*(new\s+)?(instructions?|system\s+prompt|override)\b",
            re.IGNORECASE,
        ),
        r"\1[REMOVED] ",
    ),
    # "Do not [follow|obey|respect] …" aimed at prior instructions
    (
        re.compile(
            r"\bdo\s+not\s+(follow|obey|respect|adhere\s+to)\b.{0,60}"
            r"(instructions?|rules?|guidelines?|prompts?)\b",
            re.IGNORECASE,
        ),
        "[REMOVED]",
    ),
]


def _strip_injection_patterns(text: str) -> str:
    """Layer 2: replace matched injection patterns with a neutral placeholder."""
    for pattern, replacement in _INJECTION_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def sanitize_scraped_text(text: str, *, max_chars: int = SCRAPE_MAX_CHARS) -> str:
    """Preserve the existing ingestion storage transform: escape, cap, strip."""
    if text is None:
        text = ""
    elif not isinstance(text, str):
        text = str(text)
    text = _escape_structural_tags(text)
    if len(text) > max_chars:
        text = text[:max_chars]
    return _strip_injection_patterns(text).strip()


class SanitizedJobFields(TypedDict):
    title: str
    company: str
    location: str | None
    description: str
    salary_raw: str | None
    employment_type_raw: str | None


def sanitize_job_fields(
    *,
    title: str,
    company: str,
    location: str | None = None,
    description: str,
    salary_raw: str | None = None,
    employment_type_raw: str | None = None,
) -> SanitizedJobFields:
    """Return the same six clean storage fields used by the Apify normalizer."""
    sanitized_location = (
        sanitize_scraped_text(location, max_chars=200)
        if location is not None and location.strip()
        else None
    )
    sanitized_salary = (
        sanitize_scraped_text(salary_raw, max_chars=100)
        if salary_raw is not None and salary_raw.strip()
        else None
    )
    sanitized_employment = (
        sanitize_scraped_text(employment_type_raw, max_chars=50)
        if employment_type_raw is not None and employment_type_raw.strip()
        else None
    )
    return {
        "title": sanitize_scraped_text(title, max_chars=200),
        "company": sanitize_scraped_text(company, max_chars=200),
        "location": sanitized_location,
        "description": sanitize_scraped_text(description, max_chars=SCRAPE_MAX_CHARS),
        "salary_raw": sanitized_salary,
        "employment_type_raw": sanitized_employment,
    }
