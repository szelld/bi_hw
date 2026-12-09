"""Az értékelések leggyakoribb portugál kifejezéseinek lefordítása magyarra a DeepL API-val.

A kifejezéseket az Elasticsearch `reviews` indexéből veszi (legalább MIN_DOCS értékelésben
előfordulók), a fordításokat a pipeline/mercado_lens/data/review_phrases_hu.csv fájlba írja.
A már lefordított kifejezéseket kihagyja, így újrafuttatva csak az újakat küldi el.

Előfeltétel: DeepL API-kulcs a .env fájlban (DEEPL_API_KEY=...). Az ingyenes csomag (havi
500 000 karakter) bőven elég: ~2500 kifejezés kb. 40 000 karakter.

    python scripts/translate_phrases.py --dry-run    # csak megmutatja, mennyit küldene
    python scripts/translate_phrases.py              # fordít és menti a szótárat
    docker compose up -d --build                     # az index a következő futáskor újraépül

Csak a standard könyvtárat használja.
"""
import argparse
import csv
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TARGET = ROOT / "pipeline" / "mercado_lens" / "data" / "review_phrases_hu.csv"
ELASTIC = os.environ.get("ELASTICSEARCH_URL", "http://localhost:9200")
MIN_DOCS = 8
BATCH = 50
# A DeepL a `context` mezőt csak a fordítás pontosítására használja, nem fordítja le és nem számlázza.
CONTEXT = (
    "Trechos curtos de avaliações de clientes de uma loja online brasileira, "
    "sobre a entrega, o prazo e a qualidade dos produtos comprados."
)


def read_env_key() -> str | None:
    key = os.environ.get("DEEPL_API_KEY")
    env_file = ROOT / ".env"
    if not key and env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.strip().startswith("DEEPL_API_KEY="):
                key = line.split("=", 1)[1].split("#")[0].strip().strip("\"'")
    return key or None


def http_json(url: str, payload: dict | None = None, headers: dict | None = None) -> dict:
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8") if payload is not None else None,
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        return json.loads(response.read().decode("utf-8"))


def frequent_phrases(min_docs: int) -> list[tuple[str, int]]:
    """Az indexben legalább `min_docs` értékelésben előforduló kifejezések, gyakoriság szerint."""
    body = {"size": 0, "aggs": {"p": {"terms": {"field": "phrases", "size": 50000, "min_doc_count": min_docs}}}}
    buckets = http_json(f"{ELASTIC}/reviews/_search", body)["aggregations"]["p"]["buckets"]
    return [(b["key"], b["doc_count"]) for b in buckets]


def load_existing() -> dict[str, tuple[str, int]]:
    if not TARGET.exists():
        return {}
    with open(TARGET, encoding="utf-8", newline="") as handle:
        return {r["pt"]: (r["hu"], int(r.get("doc_count") or 0)) for r in csv.DictReader(handle) if r.get("pt") and r.get("hu")}


def save(rows: dict[str, tuple[str, int]]) -> None:
    with open(TARGET, "w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(["pt", "hu", "doc_count"])
        for pt, (hu, count) in sorted(rows.items(), key=lambda item: (-item[1][1], item[0])):
            writer.writerow([pt, hu, count])


def deepl_base(key: str) -> str:
    # az ingyenes csomag kulcsai ":fx"-re végződnek, és külön végponton élnek
    return "https://api-free.deepl.com/v2" if key.endswith(":fx") else "https://api.deepl.com/v2"


def translate_batch(key: str, texts: list[str]) -> list[str]:
    payload = {"text": texts, "source_lang": "PT", "target_lang": "HU", "context": CONTEXT}
    result = http_json(f"{deepl_base(key)}/translate", payload, {"Authorization": f"DeepL-Auth-Key {key}"})
    return [t["text"].strip().lower().rstrip(".") for t in result["translations"]]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true", help="nem fordít, csak kiírja, mennyit küldene")
    parser.add_argument("--min-docs", type=int, default=MIN_DOCS, help="ennyi értékelésben kell szerepelnie egy kifejezésnek")
    args = parser.parse_args()

    phrases = frequent_phrases(args.min_docs)
    existing = load_existing()
    todo = [(pt, count) for pt, count in phrases if pt not in existing]
    characters = sum(len(pt) for pt, _ in todo)
    print(f"{len(phrases)} gyakori kifejezés az indexben, ebből {len(existing)} már le van fordítva.")
    print(f"Fordítandó: {len(todo)} kifejezés, {characters} karakter.")
    if args.dry_run or not todo:
        return 0

    key = read_env_key()
    if not key:
        print("Hiányzik a DeepL-kulcs: írd a .env fájlba (DEEPL_API_KEY=...), majd futtasd újra.", file=sys.stderr)
        return 2
    auth = {"Authorization": f"DeepL-Auth-Key {key}"}
    try:
        usage = http_json(f"{deepl_base(key)}/usage", headers=auth)
        left = usage["character_limit"] - usage["character_count"]
        print(f"DeepL-keret: {usage['character_count']} / {usage['character_limit']} karakter felhasználva.")
        if characters > left:
            print(f"A hátralévő keret ({left}) kevesebb a szükségesnél ({characters}); nem küldök semmit.", file=sys.stderr)
            return 3
        for offset in range(0, len(todo), BATCH):
            batch = todo[offset : offset + BATCH]
            for (pt, count), hu in zip(batch, translate_batch(key, [pt for pt, _ in batch])):
                if hu:
                    existing[pt] = (hu, count)
            save(existing)  # kötegenként ment: megszakítás után onnan folytatható
            print(f"  {min(offset + BATCH, len(todo))} / {len(todo)}")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")[:300]
        hint = " (403: érvénytelen kulcs; 456: elfogyott a keret)" if exc.code in (403, 456) else ""
        print(f"DeepL-hiba: HTTP {exc.code}{hint} {detail}", file=sys.stderr)
        return 1
    print(f"Kész: {len(existing)} kifejezés a szótárban -> {TARGET}")
    print("Következő lépés: docker compose up -d --build   (az index a következő futáskor újraépül)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
