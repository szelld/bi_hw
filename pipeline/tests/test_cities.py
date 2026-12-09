"""Egységteszt: városnév-normalizálás és entitásfeloldás."""
import pytest

from mercado_lens import cities

OFFICIAL_SP = cities.build_official_index(
    [
        {"code": "3550308", "name": "São Paulo - SP"},
        {"code": "3549805", "name": "São José do Rio Preto - SP"},
        {"code": "3549706", "name": "São José do Rio Pardo - SP"},
        {"code": "3545803", "name": "Santa Bárbara d'Oeste - SP"},
        {"code": "3524402", "name": "Jacareí - SP"},
        {"code": "3304557", "name": "Rio de Janeiro - RJ"},
    ]
)


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("São Paulo", "sao paulo"),
        ("  SAO   PAULO ", "sao paulo"),
        ("sao paulo - sp", "sao paulo sp"),
        ("Santa Bárbara d'Oeste", "santa barbara d oeste"),
        ("Mogi-Guaçu", "mogi guacu"),
        ("...", None),
        (None, None),
    ],
)
def test_normalize_city(raw, expected):
    assert cities.normalize_city(raw) == expected


def test_split_official_name_removes_state_suffix():
    assert cities.split_official_name("Alta Floresta D'Oeste - RO") == "Alta Floresta D'Oeste"
    assert cities.split_official_name("Brasília") == "Brasília"


def test_index_is_blocked_by_state():
    assert set(OFFICIAL_SP) == {"SP", "RJ"}
    assert "rio de janeiro" not in OFFICIAL_SP["SP"]


def test_exact_match_after_normalization():
    match = cities.match_city(cities.normalize_city("SÃO PAULO"), OFFICIAL_SP["SP"])
    assert (match.method, match.ibge_code, match.score) == ("exact", "3550308", 1.0)


def test_small_typo_is_matched_automatically():
    match = cities.match_city("santa barbara doeste", OFFICIAL_SP["SP"])
    assert match.method == "fuzzy_auto"
    assert match.ibge_code == "3545803"
    assert match.score >= cities.AUTO_THRESHOLD


def test_exact_match_wins_over_similar_neighbour():
    # két nagyon hasonló hivatalos név: a pontos egyezésnek kell nyernie
    assert cities.match_city("sao jose do rio pardo", OFFICIAL_SP["SP"]).ibge_code == "3549706"
    assert cities.match_city("sao jose do rio preto", OFFICIAL_SP["SP"]).ibge_code == "3549805"


def test_unknown_district_is_not_force_matched():
    match = cities.match_city("maresias", OFFICIAL_SP["SP"])
    assert match.method in ("review", "unresolved")
    assert match.ibge_code is None


def test_other_state_city_is_unresolved_inside_block():
    # blocking: az RJ-beli város nem illeszthető SP településeihez
    assert cities.match_city("rio de janeiro", OFFICIAL_SP["SP"]).ibge_code is None


def test_empty_input_is_unresolved():
    assert cities.match_city(None, OFFICIAL_SP["SP"]).method == "unresolved"
    assert cities.match_city("sao paulo", {}).method == "unresolved"


def test_similarity_is_symmetric_and_bounded():
    a, b = "sao luis do paraitinga", "sao luiz do paraitinga"
    assert cities.similarity(a, b) == pytest.approx(cities.similarity(b, a))
    assert 0.9 < cities.similarity(a, b) < 1.0
    assert cities.similarity(a, a) == 1.0
