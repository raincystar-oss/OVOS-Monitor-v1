from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from datetime import date

from ovos_monitor.core.config import FiltersConfig
from ovos_monitor.core.text_match import KeywordMatcher


@dataclass
class RuleFilterStats:
    total: int = 0
    included: int = 0
    excluded: int = 0
    include_keyword_hits: int = 0
    exclude_keyword_hits: int = 0
    whitelist_hits: int = 0
    blacklist_hits: int = 0
    region_include_hits: int = 0
    region_exclude_hits: int = 0
    region_limited_rejected: int = 0
    out_of_date_range: int = 0
    missing_required_include_signal: int = 0


def apply_rule_filter(
    conn: sqlite3.Connection,
    filters: FiltersConfig,
    use_lemmas: bool = True,
) -> RuleFilterStats:
    stats = RuleFilterStats()
    rows = conn.execute(
        """
        SELECT id, title, published_at, region, customer
        FROM announcements
        """
    ).fetchall()

    start_date = parse_iso_date(filters.date_from)
    end_date = parse_iso_date(filters.date_to)
    title_include_keywords = [x for x in normalize_list(filters.title_keywords_include) if x]
    customer_include_keywords = [x for x in normalize_list(filters.customer_keywords_include) if x]
    title_exclude_keywords = [x for x in normalize_list(filters.title_keywords_exclude) if x]
    customer_exclude_keywords = [x for x in normalize_list(filters.customer_keywords_exclude) if x]
    # Backward compatibility with old flat lists.
    if not title_include_keywords and filters.keywords_include:
        title_include_keywords = [x for x in normalize_list(filters.keywords_include) if x]
    if not title_exclude_keywords and filters.keywords_exclude:
        title_exclude_keywords = [x for x in normalize_list(filters.keywords_exclude) if x]

    title_include_matcher = KeywordMatcher(
        title_include_keywords,
        use_lemmas=use_lemmas,
        strict_single_word=True,
    )
    customer_include_matcher = KeywordMatcher(
        customer_include_keywords,
        use_lemmas=use_lemmas,
        strict_single_word=True,
    )
    title_exclude_matcher = KeywordMatcher(
        title_exclude_keywords,
        use_lemmas=use_lemmas,
        strict_single_word=True,
    )
    customer_exclude_matcher = KeywordMatcher(
        customer_exclude_keywords,
        use_lemmas=use_lemmas,
        strict_single_word=True,
    )
    region_limited_keywords = [x for x in normalize_list(filters.region_limited_title_keywords) if x]
    region_limited_allowed_regions = [x for x in normalize_list(filters.region_limited_allowed_regions) if x]
    title_exclude_combinations = normalize_combinations(filters.title_exclude_combinations)
    regions_include = normalize_list(filters.regions_include)
    regions_exclude = normalize_list(filters.regions_exclude)
    whitelist = normalize_list(filters.customers_whitelist)
    blacklist = normalize_list(filters.customers_blacklist)
    include_signals_enabled = bool(title_include_keywords or customer_include_keywords or whitelist or regions_include)

    for row in rows:
        stats.total += 1
        include_flag, reasons, counters = evaluate_row(
            title=row["title"],
            published_at=row["published_at"],
            region=row["region"],
            customer=row["customer"],
            start_date=start_date,
            end_date=end_date,
            title_include_keywords=title_include_keywords,
            customer_include_keywords=customer_include_keywords,
            title_exclude_keywords=title_exclude_keywords,
            customer_exclude_keywords=customer_exclude_keywords,
            title_include_matcher=title_include_matcher,
            customer_include_matcher=customer_include_matcher,
            title_exclude_matcher=title_exclude_matcher,
            customer_exclude_matcher=customer_exclude_matcher,
            region_limited_keywords=region_limited_keywords,
            region_limited_allowed_regions=region_limited_allowed_regions,
            title_exclude_combinations=title_exclude_combinations,
            regions_include=regions_include,
            regions_exclude=regions_exclude,
            whitelist=whitelist,
            blacklist=blacklist,
            include_signals_enabled=include_signals_enabled,
        )

        for key, value in counters.items():
            setattr(stats, key, getattr(stats, key) + value)

        if include_flag:
            stats.included += 1
        else:
            stats.excluded += 1

        conn.execute(
            """
            UPDATE announcements
            SET include_flag = ?, include_reason = ?
            WHERE id = ?
            """,
            (1 if include_flag else 0, "; ".join(reasons), row["id"]),
        )

    conn.commit()
    return stats


def evaluate_row(
    title: str | None,
    published_at: str | None,
    region: str | None,
    customer: str | None,
    start_date: date | None,
    end_date: date | None,
    title_include_keywords: list[str],
    customer_include_keywords: list[str],
    title_exclude_keywords: list[str],
    customer_exclude_keywords: list[str],
    title_include_matcher: KeywordMatcher,
    customer_include_matcher: KeywordMatcher,
    title_exclude_matcher: KeywordMatcher,
    customer_exclude_matcher: KeywordMatcher,
    region_limited_keywords: list[str],
    region_limited_allowed_regions: list[str],
    title_exclude_combinations: list[list[str]],
    regions_include: list[str],
    regions_exclude: list[str],
    whitelist: list[str],
    blacklist: list[str],
    include_signals_enabled: bool,
) -> tuple[bool, list[str], dict[str, int]]:
    counters = {
        "include_keyword_hits": 0,
        "exclude_keyword_hits": 0,
        "whitelist_hits": 0,
        "blacklist_hits": 0,
        "region_include_hits": 0,
        "region_exclude_hits": 0,
        "region_limited_rejected": 0,
        "out_of_date_range": 0,
        "missing_required_include_signal": 0,
    }
    reasons: list[str] = []
    include_signals: list[str] = []
    exclusion_reasons: list[str] = []

    title_norm = normalize_text(title)
    region_norm = normalize_text(region)
    customer_norm = normalize_text(customer)

    pub_date = parse_iso_date(published_at)
    if start_date and (pub_date is None or pub_date < start_date):
        exclusion_reasons.append("date_before_range")
        counters["out_of_date_range"] = 1
    if end_date and (pub_date is None or pub_date > end_date):
        exclusion_reasons.append("date_after_range")
        counters["out_of_date_range"] = 1

    if regions_exclude and matches_any(region_norm, regions_exclude):
        exclusion_reasons.append("region_excluded")
        counters["region_exclude_hits"] = 1

    if blacklist and matches_any(customer_norm, blacklist):
        exclusion_reasons.append("customer_blacklisted")
        counters["blacklist_hits"] = 1

    included_title_kw = find_matching_keywords(title_norm, title_include_keywords, title_include_matcher)
    if included_title_kw:
        include_signals.append(f"include_title_keyword:{', '.join(included_title_kw)}")
        counters["include_keyword_hits"] = 1

    included_customer_kw = find_matching_keywords(customer_norm, customer_include_keywords, customer_include_matcher)
    if included_customer_kw:
        include_signals.append(f"include_customer_keyword:{', '.join(included_customer_kw)}")
        counters["include_keyword_hits"] = 1

    if whitelist and matches_any(customer_norm, whitelist):
        include_signals.append("customer_whitelist")
        counters["whitelist_hits"] = 1

    if regions_include and matches_any(region_norm, regions_include):
        include_signals.append("region_include")
        counters["region_include_hits"] = 1

    # Exclude by title keywords only after include signals were found.
    if include_signals:
        excluded_title_kw = find_matching_keywords(title_norm, title_exclude_keywords, title_exclude_matcher)
        if excluded_title_kw:
            exclusion_reasons.append(f"exclude_title_keyword:{', '.join(excluded_title_kw)}")
            counters["exclude_keyword_hits"] = 1
        excluded_customer_kw = find_matching_keywords(customer_norm, customer_exclude_keywords, customer_exclude_matcher)
        if excluded_customer_kw:
            exclusion_reasons.append(f"exclude_customer_keyword:{', '.join(excluded_customer_kw)}")
            counters["exclude_keyword_hits"] = 1

        combo_hits = find_matching_combinations(title_norm, title_exclude_combinations, use_lemmas=title_include_matcher.use_lemmas)
        if combo_hits:
            exclusion_reasons.append(f"exclude_title_combination:{' | '.join(combo_hits)}")
            counters["exclude_keyword_hits"] = 1

    # Apply region constraint only for specific title keywords if they are the only include source.
    restricted_hits = [kw for kw in included_title_kw if kw in region_limited_keywords]
    non_restricted_title_hits = [kw for kw in included_title_kw if kw not in region_limited_keywords]
    has_non_limited_include_signal = bool(
        non_restricted_title_hits
        or included_customer_kw
        or (whitelist and matches_any(customer_norm, whitelist))
        or (regions_include and matches_any(region_norm, regions_include))
    )
    if restricted_hits and not has_non_limited_include_signal:
        if not region_limited_allowed_regions or not matches_any(region_norm, region_limited_allowed_regions):
            exclusion_reasons.append(f"region_not_allowed_for_keywords:{', '.join(restricted_hits)}")
            counters["region_limited_rejected"] = 1

    if exclusion_reasons:
        reasons.extend(exclusion_reasons)
        return False, reasons, counters

    if include_signals_enabled and not include_signals:
        counters["missing_required_include_signal"] = 1
        reasons.append("no_include_signal")
        return False, reasons, counters

    reasons.extend(include_signals or ["passed_base_filters"])
    return True, reasons, counters


def parse_iso_date(value: str | None) -> date | None:
    if not value:
        return None
    match = re.search(r"(\d{4})-(\d{2})-(\d{2})", value)
    if not match:
        return None
    try:
        return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return None


def normalize_text(value: str | None) -> str:
    return re.sub(r"\s+", " ", (value or "").strip().lower())


def normalize_list(values: list[str]) -> list[str]:
    return [normalize_text(x) for x in values if normalize_text(x)]


def matches_any(haystack: str, needles: list[str]) -> bool:
    return any(needle in haystack for needle in needles)


def find_matching_keywords(text: str, keywords: list[str], matcher: KeywordMatcher) -> list[str]:
    if not keywords:
        return []
    return matcher.match(text)


def normalize_combinations(raw: list[list[str]]) -> list[list[str]]:
    out: list[list[str]] = []
    for combo in raw:
        terms = [normalize_text(x) for x in combo if normalize_text(x)]
        if len(terms) >= 2:
            out.append(terms)
    return out


def find_matching_combinations(text: str, combinations: list[list[str]], use_lemmas: bool) -> list[str]:
    if not text or not combinations:
        return []
    hits: list[str] = []
    for combo in combinations:
        all_found = True
        for term in combo:
            matcher = KeywordMatcher([term], use_lemmas=use_lemmas, strict_single_word=True)
            if not matcher.match(text):
                all_found = False
                break
        if all_found:
            hits.append(" + ".join(combo))
    return hits
