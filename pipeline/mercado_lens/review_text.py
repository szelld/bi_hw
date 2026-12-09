"""Az értékelésszövegek kifejezés-elemzése: 2–3 szavas kifejezések és magyar fordításuk.

Miért kifejezések, és nem szavak: egyetlen szó a szövegkörnyezete nélkül félrevezető. A
"não foi entregue" (nem lett kiszállítva) szavanként számolva az "entregue" (kiszállítva) szót
erősítené – mintha a vevők a kiszállításra panaszkodnának, nem a hiányára. A 2–3 szavas kifejezés
megőrzi a tagadást és a tárgyat ("não recebi", "produto errado", "dentro do prazo").

A magyar megfelelőket gépi fordító (DeepL) adja kifejezésenként; a fordítások a
`data/review_phrases_hu.csv` fájlban vannak (előállítás: scripts/translate_phrases.py), így a
pipeline futásához nem kell API-kulcs és internet.
"""
from __future__ import annotations

import csv
import hashlib
import re
from functools import lru_cache
from pathlib import Path

PHRASES_HU_FILE = Path(__file__).resolve().parent / "data" / "review_phrases_hu.csv"

# A kifejezés-kinyerés szabályainak verziója: ha a szabályok változnak, növelni kell
# (az index ilyenkor – és a szótár változásakor – újraépül).
RULES_VERSION = 2

MIN_WORDS, MAX_WORDS = 2, 3
# Tagadással kezdődő kifejezés egy szóval hosszabb lehet ("não recebi o produto").
MAX_WORDS_NEGATED = 4
NEGATIONS = frozenset({"não", "nunca", "nem", "sem"})

# Funkciószavak: kifejezés nem kezdődhet és nem végződhet ilyennel (a közepén maradhatnak:
# "dentro do prazo", "não foi entregue"). A tagadások (não, nem, nunca, sem) és a tartalmas
# határozók (ainda, até, agora, já, muito) szándékosan NINCSENEK a listán.
EDGE_STOPWORDS = frozenset(
    """
    a o as os um uma uns umas de do da dos das em no na nos nas num numa por pelo pela pelos pelas
    para pra pro com e ou mas que se como quando onde porque pq pois porém porem também tambem só so
    me mim meu minha meus minhas eu ele ela eles elas você voce vocês voces vc vcs nós nos lhe te tu
    seu sua seus suas este esta estes estas esse essa esses essas isso isto aquele aquela aquilo
    ao aos à às é e foi foram era eram ser sido sendo está esta estou estava estão estao são sao
    tem têm tinha ter tive há ha vai vou q lannister stark baratheon targaryen
    """.split()
)

_SEGMENT_BREAK = re.compile(r"[.!?;:,()\[\]\"\n\r/]+")
_TOKEN = re.compile(r"[^\W_]+", re.UNICODE)


def tokenize(segment: str) -> list[str | None]:
    """Kisbetűs szavak; a számot tartalmazó token None (kifejezés nem ívelhet át rajta)."""
    tokens: list[str | None] = []
    for raw in _TOKEN.findall(segment.lower()):
        if not raw.isalpha():
            tokens.append(None)
        else:
            tokens.append("não" if raw == "nao" else raw)  # az ékezet nélkül írt tagadás egységesítése
    return tokens


def extract_phrases(text: str | None) -> list[str]:
    """Egy értékelés 2–3 szavas kifejezései (dokumentumonként egyszer, az előfordulás sorrendjében)."""
    if not text:
        return []
    found: dict[str, None] = {}
    for segment in _SEGMENT_BREAK.split(text):
        tokens = tokenize(segment)
        for start in range(len(tokens)):
            first = tokens[start]
            if first is None or first in EDGE_STOPWORDS or len(first) < 2:
                continue
            # a tagadás utáni csonk ("não | recebi o produto") az ellenkezőjét jelentené: kihagyjuk
            if start > 0 and tokens[start - 1] in NEGATIONS:
                continue
            longest = MAX_WORDS_NEGATED if first in NEGATIONS else MAX_WORDS
            for size in range(MIN_WORDS, longest + 1):
                window = tokens[start : start + size]
                if len(window) < size or any(t is None for t in window):
                    break
                last = window[-1]
                # funkciószóra vagy tagadásra végződő töredék ("ainda não", "recebi o") nem kifejezés
                if last in EDGE_STOPWORDS or last in NEGATIONS or len(last) < 2:
                    continue
                found[" ".join(window)] = None
    return list(found)


@lru_cache(maxsize=4)
def load_phrases_hu(path: Path = PHRASES_HU_FILE) -> dict[str, str]:
    """Portugál kifejezés -> magyar fordítás (DeepL)."""
    phrases: dict[str, str] = {}
    if not path.exists():
        return phrases
    with open(path, encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            pt, hu = (row.get("pt") or "").strip().lower(), (row.get("hu") or "").strip().lower()
            if pt and hu:
                phrases[pt] = hu
    return phrases


def translate(phrase: str, dictionary: dict[str, str] | None = None) -> str | None:
    """Egy portugál kifejezés magyarul, vagy None, ha még nincs lefordítva."""
    return (dictionary if dictionary is not None else load_phrases_hu()).get(phrase.strip().lower())


def translate_phrases(phrases: list[str], dictionary: dict[str, str] | None = None) -> list[str]:
    """A lefordított kifejezések (ismétlődés nélkül); a szótárból hiányzók kimaradnak."""
    dictionary = dictionary if dictionary is not None else load_phrases_hu()
    return list(dict.fromkeys(dictionary[p] for p in phrases if p in dictionary))


def text_version(dictionary: dict[str, str] | None = None) -> str:
    """A szabályok és a szótár ujjlenyomata: ha változik, az értékelés-index újraépül."""
    dictionary = dictionary if dictionary is not None else load_phrases_hu()
    digest = hashlib.md5(f"rules={RULES_VERSION};min={MIN_WORDS};max={MAX_WORDS}".encode())
    digest.update(" ".join(sorted(EDGE_STOPWORDS)).encode("utf-8"))
    for pt, hu in sorted(dictionary.items()):
        digest.update(f"{pt}\t{hu}\n".encode("utf-8"))
    return digest.hexdigest()[:12]
