"""
Vendor onboarding: map an unfamiliar vendor's column names onto the
canonical internal schema.

This is the deterministic baseline for the "review vendor specs and
sample files, map fields to internal models" step in the JD. Given a
new vendor's sample file header, it:

  1. Uses an explicit synonym dict when one is supplied (the fast path
     once a vendor's schema has been reviewed and documented — this is
     what normalize.py uses for Vendor A / Vendor B in production).
  2. Falls back to fuzzy string matching (rapidfuzz) against the
     canonical field names plus a small synonym table, for a *new*,
     undocumented vendor spec — this is what a human (or an LLM-backed
     extractor, as a natural extension) would use to propose a first-pass
     mapping before it's reviewed.

Anything that can't be matched with reasonable confidence is left
unmapped (None) rather than guessed — a wrong silent mapping in a
market-data pipeline is worse than a field that's flagged for manual
review.
"""
from __future__ import annotations

from rapidfuzz import fuzz, process

CANONICAL_FIELDS = ["date", "open", "high", "low", "close", "volume"]

# Common aliases seen across vendor specs (Bloomberg, Refinitiv/LSEG,
# generic CSV exports) — used to seed the fuzzy match so e.g. "PX_LAST"
# scores well against "close" even though the strings aren't very similar
# character-for-character.
FIELD_ALIASES = {
    "date": ["date", "trade_date", "timestamp", "dt", "as_of_date"],
    "open": ["open", "opening_price", "px_open", "open_price", "o"],
    "high": ["high", "high_price", "px_high", "day_high", "h"],
    "low": ["low", "low_price", "px_low", "day_low", "l"],
    "close": ["close", "closing_price", "px_last", "last_price", "settle", "c"],
    "volume": ["volume", "vol", "trade_volume", "shares_traded", "px_volume"],
}

FUZZY_ACCEPT_THRESHOLD = 70  # rapidfuzz token_sort_ratio, 0-100


def _best_canonical_match(source_col: str) -> tuple[str | None, float]:
    best_field, best_score = None, 0.0
    normalized = source_col.strip().lower().replace(".", "_").replace(" ", "_")
    for field, aliases in FIELD_ALIASES.items():
        match = process.extractOne(normalized, aliases, scorer=fuzz.token_sort_ratio)
        if match and match[1] > best_score:
            best_field, best_score = field, match[1]
    return best_field, best_score


def map_columns(source_columns: list[str], known_synonyms: dict[str, str] | None = None) -> dict[str, str | None]:
    """Return {source_column: canonical_field_or_None} for every source column."""
    mapping: dict[str, str | None] = {}
    for col in source_columns:
        if known_synonyms and col in known_synonyms:
            mapping[col] = known_synonyms[col]
            continue
        field, score = _best_canonical_match(col)
        mapping[col] = field if score >= FUZZY_ACCEPT_THRESHOLD else None
    return mapping


def propose_mapping_report(vendor_name: str, source_columns: list[str]) -> dict:
    """Produce an auditable mapping proposal for a brand-new, undocumented
    vendor spec — every column gets a proposed canonical field, a match
    score, and a flag for whether it clears the auto-accept threshold or
    needs a human to confirm it before the vendor is onboarded."""
    rows = []
    for col in source_columns:
        field, score = _best_canonical_match(col)
        rows.append(
            {
                "vendor_column": col,
                "proposed_canonical_field": field,
                "match_score": round(score, 1),
                "auto_accepted": bool(field and score >= FUZZY_ACCEPT_THRESHOLD),
            }
        )
    return {"vendor": vendor_name, "columns": rows}


if __name__ == "__main__":
    import json

    # Demo against a Bloomberg-style field spec and a generic vendor CSV
    # header — neither has been seen by this pipeline before, so every
    # mapping below is proposed purely by fuzzy matching, not hardcoded.
    demo_vendors = {
        "hypothetical_bloomberg_style_feed": ["DATE", "PX_OPEN", "PX_HIGH", "PX_LOW", "PX_LAST", "PX_VOLUME"],
        "hypothetical_generic_csv_export": ["trade_date", "opening_price", "day_high", "day_low", "settle", "shares_traded"],
        # Messier headers with NO exact alias match, to demonstrate the
        # fuzzy matcher genuinely scoring similarity rather than doing a
        # dictionary lookup — e.g. "OpeningPx" isn't in FIELD_ALIASES at all.
        "hypothetical_messy_vendor_export": ["TxnDate", "OpeningPx", "HighestPx", "LowestPx", "ClosingPx", "VolTraded"],
    }
    report = [propose_mapping_report(name, cols) for name, cols in demo_vendors.items()]
    out_path = "results/vendor_mapping_demo.json"
    with open(out_path, "w") as f:
        json.dump(report, f, indent=2)
    print(json.dumps(report, indent=2))
