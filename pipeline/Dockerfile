FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.10.9 /uv /usr/local/bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/home \
    DBT_PROJECT_DIR=/opt/pipeline/dbt \
    DBT_PROFILES_DIR=/opt/pipeline/dbt \
    DATA_DIR=/data

WORKDIR /opt/pipeline

# 1) Csak a lock-fájl szerinti függőségek (jól cache-elhető réteg)
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# 2) A projekt kódja
COPY mercado_lens ./mercado_lens
COPY dbt ./dbt
RUN uv sync --frozen --no-dev

# 3) dbt csomagok + manifest (a Dagster ebből olvassa be a modelleket assetként).
#    A profil értékei egyezzenek a futáskoriakkal (Compose), különben a dbt minden futásnál
#    teljes újraelemzést végez ("profile has changed"), ami naponta ~10 mp.
ENV POSTGRES_HOST=postgres POSTGRES_PORT=5432 POSTGRES_USER=bi POSTGRES_PASSWORD=bi_password DWH_DB=dwh
RUN cd dbt && dbt deps && dbt parse

RUN mkdir -p $DAGSTER_HOME /data
COPY dagster.yaml $DAGSTER_HOME/dagster.yaml
COPY workspace.yaml ./workspace.yaml

EXPOSE 3000
