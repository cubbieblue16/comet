"""Helpers for the SCRAPER_TIMEOUT_OVERRIDES setting."""

import math

SCRAPE_CONTEXTS = ("live", "background")


def normalize_scraper_name(name: str) -> str:
    """Lower-case a scraper name and drop an optional "Scraper" suffix.

    "MediaFusion", "mediafusion" and "MediaFusionScraper" all give "mediafusion".
    """
    if type(name) is not str:
        raise ValueError("scraper name must be a string")

    normalized = name.strip().casefold()
    normalized = normalized.removesuffix("scraper")
    if not normalized or not normalized.isalnum():
        raise ValueError(f"invalid scraper name: {name!r}")
    return normalized


def normalize_scraper_timeout_selector(selector: str) -> str:
    """Normalise "<scraper>" or "<scraper>:<context>" (context: live/background)."""
    if type(selector) is not str:
        raise ValueError("scraper timeout selector must be a string")

    parts = selector.strip().split(":")
    if len(parts) > 2:
        raise ValueError(f"invalid scraper timeout selector: {selector!r}")

    scraper_name = normalize_scraper_name(parts[0])
    if len(parts) == 1:
        return scraper_name

    context = parts[1].strip().casefold()
    if context not in SCRAPE_CONTEXTS:
        raise ValueError(f"invalid scraper timeout context in selector: {selector!r}")
    return f"{scraper_name}:{context}"


def normalize_scraper_timeout_value(value) -> float:
    if isinstance(value, bool):
        raise ValueError("scraper timeouts must be finite numbers greater than zero")
    try:
        normalized = float(value)
    except (TypeError, ValueError):
        raise ValueError(
            "scraper timeouts must be finite numbers greater than zero"
        ) from None
    if not math.isfinite(normalized) or normalized <= 0:
        raise ValueError("scraper timeouts must be finite numbers greater than zero")
    return normalized


def normalize_scraper_timeout_overrides(value) -> dict[str, float]:
    if not isinstance(value, dict):
        raise ValueError("SCRAPER_TIMEOUT_OVERRIDES must be a JSON object")

    normalized: dict[str, float] = {}
    for selector, timeout in value.items():
        normalized_selector = normalize_scraper_timeout_selector(selector)
        if normalized_selector in normalized:
            raise ValueError(
                "SCRAPER_TIMEOUT_OVERRIDES contains duplicate normalized "
                f"selector {normalized_selector!r}"
            )
        normalized[normalized_selector] = normalize_scraper_timeout_value(timeout)
    return normalized
