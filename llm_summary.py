"""LLM summary helper with safe fallback."""
import os
from typing import Iterable, List, Tuple

import requests


def fallback_summary(keywords: List[Tuple[str, int]]) -> str:
    if not keywords:
        return "Waiting for enough live headlines to identify the current news pulse."
    terms = ", ".join([w for w, _ in keywords[:15]])
    return (
        "Current storylines appear to cluster around these live keywords: "
        f"{terms}. Add an OPENAI_API_KEY or ANTHROPIC_API_KEY for a narrative LLM summary."
    )[:500]


def summarize_keywords(keywords: Iterable[Tuple[str, int]]) -> str:
    keyword_list = list(keywords)[:15]
    if not keyword_list:
        return fallback_summary(keyword_list)

    prompt = (
        "You are a media-monitoring analyst. Based only on these top live news keywords "
        f"with counts: {keyword_list}. Write one paragraph, max 80 words. Mention at least "
        "three named storylines or themes. Do not invent facts beyond the keywords."
    )

    try:
        if os.getenv("OPENAI_API_KEY"):
            response = requests.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {os.environ['OPENAI_API_KEY']}", "Content-Type": "application/json"},
                json={
                    "model": os.getenv("OPENAI_MODEL", "gpt-4o-mini"),
                    "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0.2,
                    "max_tokens": 120,
                },
                timeout=20,
            )
            response.raise_for_status()
            return response.json()["choices"][0]["message"]["content"].strip()

        if os.getenv("ANTHROPIC_API_KEY"):
            response = requests.post(
                "https://api.anthropic.com/v1/messages",
                headers={
                    "x-api-key": os.environ["ANTHROPIC_API_KEY"],
                    "anthropic-version": "2023-06-01",
                    "Content-Type": "application/json",
                },
                json={
                    "model": os.getenv("ANTHROPIC_MODEL", "claude-3-haiku-20240307"),
                    "max_tokens": 120,
                    "messages": [{"role": "user", "content": prompt}],
                },
                timeout=20,
            )
            response.raise_for_status()
            return response.json()["content"][0]["text"].strip()
    except Exception as exc:
        print(f"LLM API failed; using fallback. Reason: {exc}")

    return fallback_summary(keyword_list)
