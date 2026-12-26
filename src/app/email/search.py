"""Fast deterministic account-scoped email lookup without LLM or graph blocking."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Sequence

from app.models.email import EmailMessage

_STOPWORDS = frozenset({
    "a", "about", "an", "and", "any", "are", "at", "by", "can", "check",
    "containing", "did", "do", "does", "email", "emails", "find", "for",
    "from", "get", "got", "has", "have", "i", "in", "inbox", "is", "list",
    "look", "mail", "mails", "me", "mention", "mentioning", "message",
    "messages", "my", "of", "on", "or", "please", "received", "regarding",
    "search", "send", "sent", "show", "tell", "that", "the", "there", "to",
    "was", "were", "what", "when", "which", "who", "with",
    "brief", "briefly", "detail", "details", "explain", "give", "last",
    "latest", "newest", "oldest", "recent", "sentence", "sentences",
    "short", "summarize", "summary",
})

_LOOKUP_INTENT_RE = re.compile(
    r"^\s*(?:"
    r"is\s+there\s+any\s+(?:e?mail|mails|message|messages)|"
    r"are\s+there\s+any\s+(?:e?mail|mails|message|messages)|"
    r"do\s+i\s+have\s+(?:any\s+)?(?:e?mail|mails|message|messages)|"
    r"did\s+i\s+(?:get|receive)\s+(?:any\s+)?(?:e?mail|mails|message|messages)|"
    r"any\s+(?:e?mail|mails|message|messages)\s+(?:from|about|mentioning|with|regarding|on)|"
    r"(?:find|search|show|list|check)\s+(?:my\s+)?(?:e?mail|mails|message|messages|inbox)"
    r")\b",
    re.IGNORECASE,
)

_FROM_CLAUSE_RE = re.compile(
    r"\bfrom\s+([A-Za-z0-9_.+-]+(?:@[A-Za-z0-9-]+\.[A-Za-z0-9.-]+)?(?:\s+[A-Za-z0-9_.+-]+){0,2})",
    re.IGNORECASE,
)

_DATE_TOKEN_RE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
_WORD_TOKEN_RE = re.compile(r"[A-Za-z0-9_.@+-]+")


@dataclass(frozen=True)
class ParsedEmailLookup:
    raw_query: str
    is_deterministic_lookup: bool
    sender_terms: tuple[str, ...]
    keyword_terms: tuple[str, ...]
    date_terms: tuple[str, ...]

    @property
    def search_query(self) -> str:
        terms = list(dict.fromkeys([*self.sender_terms, *self.keyword_terms, *self.date_terms]))
        return " ".join(terms) if terms else self.raw_query.strip()


def parse_email_lookup(query: str) -> ParsedEmailLookup:
    """Extract sender, keyword, and date terms and detect deterministic lookup questions."""
    text = query.strip()
    is_lookup = bool(_LOOKUP_INTENT_RE.search(text))

    sender_terms: list[str] = []
    for match in _FROM_CLAUSE_RE.finditer(text):
        phrase = match.group(1).strip(" ?!.,;:\"'")
        for tok in _WORD_TOKEN_RE.findall(phrase):
            low = tok.lower()
            if low in _STOPWORDS:
                break
            sender_terms.append(tok)

    date_terms = _DATE_TOKEN_RE.findall(text)

    keyword_terms: list[str] = []
    sender_lower = {s.lower() for s in sender_terms}
    date_set = set(date_terms)
    for tok in _WORD_TOKEN_RE.findall(text):
        low = tok.lower()
        if low in _STOPWORDS or low in sender_lower or tok in date_set:
            continue
        if len(tok) <= 1:
            continue
        keyword_terms.append(tok)

    # A simple "from X" query without reasoning verbs is also deterministic.
    if not is_lookup and sender_terms and len(_WORD_TOKEN_RE.findall(text)) <= 8:
        if not any(w in text.lower() for w in ("summarize", "summary", "explain", "why", "draft", "reply", "analyze", "compare")):
            is_lookup = True

    return ParsedEmailLookup(
        raw_query=query,
        is_deterministic_lookup=is_lookup,
        sender_terms=tuple(dict.fromkeys(sender_terms)),
        keyword_terms=tuple(dict.fromkeys(keyword_terms)),
        date_terms=tuple(dict.fromkeys(date_terms)),
    )


def search_local_emails_fast(
    messages: Sequence[EmailMessage],
    parsed: ParsedEmailLookup,
    *,
    limit: int = 10,
) -> tuple[list[EmailMessage], list[EmailMessage], list[EmailMessage]]:
    """Return (sender_matches, content_matches, combined_ordered_hits)."""
    sender_matches: list[EmailMessage] = []
    content_matches: list[EmailMessage] = []
    seen_ids: set[str] = set()

    sender_needles = [t.lower() for t in parsed.sender_terms]
    content_needles = [t.lower() for t in (*parsed.sender_terms, *parsed.keyword_terms)]
    date_needles = [t.lower() for t in parsed.date_terms]

    for msg in messages:
        sender_low = msg.sender.lower()
        subj_low = msg.subject.lower()
        body_low = msg.body_text.lower()
        date_str = msg.sent_at.isoformat().lower() if hasattr(msg.sent_at, "isoformat") else str(msg.sent_at).lower()

        if date_needles and not all(d in date_str for d in date_needles):
            continue

        if sender_needles and any(n in sender_low for n in sender_needles):
            sender_matches.append(msg)
            seen_ids.add(msg.email_id)
            continue

        if content_needles and any(n in subj_low or n in body_low or n in sender_low for n in content_needles):
            if msg.email_id not in seen_ids:
                content_matches.append(msg)
                seen_ids.add(msg.email_id)
        elif not content_needles and date_needles:
            content_matches.append(msg)
            seen_ids.add(msg.email_id)

    combined = [*sender_matches, *content_matches][:limit]
    return sender_matches[:limit], content_matches[:limit], combined


def format_deterministic_lookup_answer(
    parsed: ParsedEmailLookup,
    sender_matches: Sequence[EmailMessage],
    content_matches: Sequence[EmailMessage],
    *,
    gmail_api_checked: bool = False,
) -> str:
    """Format an immediate, citation-backed answer distinguishing sender vs subject/body hits."""
    if not sender_matches and not content_matches:
        terms = parsed.search_query or parsed.raw_query.strip()
        suffix = " (checked local inbox and read-only Gmail search)" if gmail_api_checked else " in the synchronized local inbox"
        return f"No matching emails were found for \"{terms}\"{suffix}."

    lines: list[str] = []
    if sender_matches:
        lines.append(f"Found {len(sender_matches)} sender match(es):")
        for m in sender_matches:
            sent = m.sent_at.strftime("%Y-%m-%d %H:%M UTC") if hasattr(m.sent_at, "strftime") else str(m.sent_at)
            lines.append(f"- [Sender match] \"{m.subject}\" from {m.sender} ({sent}) [email_id={m.email_id}]")
    if content_matches:
        lines.append(f"Found {len(content_matches)} subject/body match(es):")
        for m in content_matches:
            sent = m.sent_at.strftime("%Y-%m-%d %H:%M UTC") if hasattr(m.sent_at, "strftime") else str(m.sent_at)
            lines.append(f"- [Subject/Body match] \"{m.subject}\" from {m.sender} ({sent}) [email_id={m.email_id}]")
    return "\n".join(lines)
