"""Superset-beállítások a helyi demóhoz."""
import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "mercado-lens-local-demo-secret-key-change-me")

SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://{os.environ.get('POSTGRES_USER', 'bi')}:{os.environ.get('POSTGRES_PASSWORD', 'bi_password')}"
    f"@{os.environ.get('POSTGRES_HOST', 'postgres')}:5432/superset"
)

# Helyi demó: a dashboardokat REST API-n keresztül hozzuk létre, CSRF-token nélkül.
WTF_CSRF_ENABLED = False
TALISMAN_ENABLED = False

FEATURE_FLAGS = {
    "DASHBOARD_CROSS_FILTERS": True,   # keresztszűrés a diagramok között
    "DRILL_BY": True,                  # lefúrás: régió -> állam -> település -> eladó
    "DRILL_TO_DETAIL": True,
    "DASHBOARD_NATIVE_FILTERS": True,
}

SUPERSET_WEBSERVER_TIMEOUT = 120
ROW_LIMIT = 50000
