"""Entitásfeloldás: az Olist eltérő írásmódú városnevei -> hivatalos IBGE-település.

Lépések: normalizálás -> blocking (csak azonos államon belül) -> hasonlóság (rapidfuzz:
Jaro–Winkler és token-alapú arány) -> döntés küszöbök szerint.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from rapidfuzz import fuzz, process
from rapidfuzz.distance import JaroWinkler
from unidecode import unidecode

AUTO_THRESHOLD = 0.92    # efölött automatikus az illesztés
REVIEW_THRESHOLD = 0.85  # e és az AUTO között kézi ellenőrzésre vár (seeds/city_overrides.csv)

UF_CODES = {
    "11": "RO", "12": "AC", "13": "AM", "14": "RR", "15": "PA", "16": "AP", "17": "TO",
    "21": "MA", "22": "PI", "23": "CE", "24": "RN", "25": "PB", "26": "PE", "27": "AL", "28": "SE", "29": "BA",
    "31": "MG", "32": "ES", "33": "RJ", "35": "SP",
    "41": "PR", "42": "SC", "43": "RS",
    "50": "MS", "51": "MT", "52": "GO", "53": "DF",
}

_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def normalize_city(name: str | None) -> str | None:
    """Kisbetű, ékezetek le, írásjelek és felesleges szóközök törlése.

    Megfelel a Postgres-oldali public.normalize_city függvénynek.
    """
    if name is None:
        return None
    normalized = _NON_ALNUM.sub(" ", unidecode(name).lower()).strip()
    return normalized or None


def split_official_name(name: str) -> str:
    """SIDRA-név: 'Alta Floresta D'Oeste - RO' -> 'Alta Floresta D'Oeste'"""
    return name.rsplit(" - ", 1)[0] if " - " in name else name


def similarity(a: str, b: str, **_ignored) -> float:
    """0–1 közötti hasonlóság: Jaro–Winkler és a token-sorrendtől független arány átlaga.

    A JW a hosszú közös előtagot jutalmazza (elgépelés a szó végén), a token-arány a
    szórendet és a teljes karakterkészletet nézi; az átlaguk kevésbé hajlamos a
    'sao jose do rio preto' ~ 'sao jose do rio pardo' típusú hamis egyezésre.
    """
    return 0.5 * JaroWinkler.normalized_similarity(a, b) + 0.5 * fuzz.token_sort_ratio(a, b) / 100.0


@dataclass(frozen=True)
class Match:
    ibge_code: str | None
    city_name: str | None
    score: float
    method: str  # exact | fuzzy_auto | review | unresolved
    candidate: str | None = None


def match_city(city_norm: str | None, official: dict[str, tuple[str, str]]) -> Match:
    """Egy normalizált névváltozat illesztése az állam hivatalos településeihez.

    `official`: normalizált hivatalos név -> (IBGE-kód, hivatalos név), egyetlen államra (blocking).
    """
    if not city_norm or not official:
        return Match(None, None, 0.0, "unresolved")
    if city_norm in official:
        code, name = official[city_norm]
        return Match(code, name, 1.0, "exact")
    best = process.extractOne(city_norm, list(official.keys()), scorer=similarity, processor=None)
    if best is None:
        return Match(None, None, 0.0, "unresolved")
    candidate_norm, score, _ = best
    code, name = official[candidate_norm]
    if score >= AUTO_THRESHOLD:
        return Match(code, name, round(score, 4), "fuzzy_auto")
    if score >= REVIEW_THRESHOLD:
        return Match(None, None, round(score, 4), "review", candidate=f"{code}|{name}")
    return Match(None, None, round(score, 4), "unresolved", candidate=f"{code}|{name}")


def build_official_index(rows: list[dict]) -> dict[str, dict[str, tuple[str, str]]]:
    """IBGE-településlista -> állam -> {normalizált név: (kód, név)}"""
    index: dict[str, dict[str, tuple[str, str]]] = {}
    for row in rows:
        state = UF_CODES.get(str(row["code"])[:2])
        if state is None:
            continue
        name = split_official_name(row["name"])
        index.setdefault(state, {})[normalize_city(name)] = (str(row["code"]), name)
    return index
