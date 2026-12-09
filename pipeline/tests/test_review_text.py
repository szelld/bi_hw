"""Egységteszt: kifejezés-kinyerés az értékelésszövegekből és a magyar szótár alkalmazása."""
from mercado_lens import review_text as rt
from mercado_lens.assets.search import to_document


def test_negation_stays_inside_the_phrase():
    phrases = rt.extract_phrases("Não foi entregue.")
    assert phrases == ["não foi entregue"]


def test_fragment_after_negation_is_not_a_phrase():
    """A "não recebi o produto" nem adhat "recebi o produto" kifejezést – az az ellenkezőjét jelentené."""
    phrases = rt.extract_phrases("Ainda não recebi o produto")
    assert "não recebi" in phrases and "não recebi o produto" in phrases and "ainda não recebi" in phrases
    assert "recebi o produto" not in phrases
    assert "ainda não" not in phrases  # tagadásra végződő töredék


def test_positive_statement_keeps_its_phrase():
    assert "recebi o produto" in rt.extract_phrases("Recebi o produto antes do prazo")
    assert "antes do prazo" in rt.extract_phrases("Recebi o produto antes do prazo")


def test_unaccented_negation_is_normalized():
    assert rt.extract_phrases("nao chegou") == ["não chegou"]
    assert rt.extract_phrases("NÃO CHEGOU") == ["não chegou"]


def test_phrases_do_not_cross_punctuation_or_numbers():
    phrases = rt.extract_phrases("Produto errado, entrega rápida. Chegou em 2 dias")
    assert "produto errado" in phrases and "entrega rápida" in phrases
    assert "errado entrega" not in phrases
    assert not any("2" in p or "em dias" in p for p in phrases)


def test_phrases_never_start_or_end_with_function_words():
    text = "O produto que eu comprei não é igual ao da foto e a loja não me respondeu"
    for phrase in rt.extract_phrases(text):
        words = phrase.split()
        assert rt.MIN_WORDS <= len(words) <= rt.MAX_WORDS_NEGATED
        assert words[0] not in rt.EDGE_STOPWORDS and words[-1] not in rt.EDGE_STOPWORDS
        assert words[-1] not in rt.NEGATIONS


def test_each_phrase_once_per_review():
    phrases = rt.extract_phrases("Muito bom. Muito bom! Muito bom")
    assert phrases == ["muito bom"]


def test_empty_text_has_no_phrases():
    assert rt.extract_phrases(None) == [] and rt.extract_phrases("") == [] and rt.extract_phrases("ok") == []


def test_translation_uses_dictionary_and_skips_unknown():
    dictionary = {"não recebi": "nem kaptam meg", "produto errado": "rossz termék"}
    assert rt.translate("Não recebi", dictionary) == "nem kaptam meg"
    assert rt.translate("entrega rápida", dictionary) is None
    assert rt.translate_phrases(["não recebi", "entrega rápida", "produto errado", "não recebi"], dictionary) == [
        "nem kaptam meg", "rossz termék",
    ]


def test_text_version_changes_with_dictionary():
    a = rt.text_version({"não recebi": "nem kaptam meg"})
    assert a == rt.text_version({"não recebi": "nem kaptam meg"})
    assert a != rt.text_version({"não recebi": "nem kaptam meg", "muito bom": "nagyon jó"})


def test_document_gets_phrases():
    doc = to_document({"review_id": "r", "order_id": "o", "review_score": 1, "comment_message": "Não recebi o produto"})
    assert doc["phrases"] == ["não recebi", "não recebi o produto"]
    assert "phrases" not in to_document({"review_id": "r", "order_id": "o", "review_score": 5, "comment_message": None})
