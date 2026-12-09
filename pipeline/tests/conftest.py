"""Közös fixture-ök. Az integrációs tesztek futó adattárházat igényelnek (docker compose up);
ha nem érhető el, kimaradnak (skip), nem buknak."""
import pytest
from sqlalchemy import text

from mercado_lens import resources


def _dwh_available() -> bool:
    try:
        with resources.engine().connect() as conn:
            conn.execute(text("select 1"))
        return True
    except Exception:
        return False


@pytest.fixture(scope="session")
def dwh():
    if not _dwh_available():
        pytest.skip("Az adattárház nem érhető el (indítsd el: docker compose up -d)")
    return resources.engine()


@pytest.fixture(scope="session")
def replay_day(dwh):
    """A legutóbb sikeresen feldolgozott visszajátszott nap (None, ha még nem futott a pipeline)."""
    day = resources.scalar("select max(replay_day_end) from dq.replay_log")
    if day is None:
        pytest.skip("A pipeline még egy napot sem dolgozott fel")
    return day
