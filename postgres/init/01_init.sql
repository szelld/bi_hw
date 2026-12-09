-- Egy Postgres-példány, három adatbázis: dwh (adattárház), dagster és superset (metaadat).
CREATE DATABASE dagster;
CREATE DATABASE superset;
CREATE DATABASE dwh;

\connect dwh

CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS unaccent;

CREATE SCHEMA IF NOT EXISTS source;        -- szimulált operatív rendszer (a Kaggle CSV-k változatlanul)
CREATE SCHEMA IF NOT EXISTS raw;           -- nyers, naponta érkező adat
CREATE SCHEMA IF NOT EXISTS staging;       -- tisztított nézetek
CREATE SCHEMA IF NOT EXISTS intermediate;  -- dúsítás, entitásfeloldás
CREATE SCHEMA IF NOT EXISTS mart;          -- csillagséma + KPI-k
CREATE SCHEMA IF NOT EXISTS quarantine;    -- elkülönített hibás sorok, dbt tesztek hibás sorai
CREATE SCHEMA IF NOT EXISTS analysis;      -- Python elemzések eredményei
CREATE SCHEMA IF NOT EXISTS dq;            -- adatminőségi napló

CREATE TABLE IF NOT EXISTS dq.validation_results (
    validated_at   timestamptz NOT NULL DEFAULT now(),
    run_id         text,
    replay_day     date,
    asset          text NOT NULL,
    suite          text NOT NULL,
    expectation    text NOT NULL,
    column_name    text,
    success        boolean NOT NULL,
    severity       text NOT NULL,
    element_count  bigint,
    unexpected_count bigint,
    details        text
);

CREATE TABLE IF NOT EXISTS dq.replay_log (
    finished_at      timestamptz NOT NULL DEFAULT now(),
    run_id           text,
    replay_day_start date NOT NULL,
    replay_day_end   date NOT NULL,
    days             integer NOT NULL,
    duration_seconds double precision,
    indexed_reviews  integer
);

-- Városnév-normalizálás (entitásfeloldás 1. lépése): kisbetű, ékezetek le, írásjelek és
-- felesleges szóközök törlése. A Python-oldali megfelelője: mercado_lens.cities.normalize_city
CREATE OR REPLACE FUNCTION public.normalize_city(t text) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT nullif(trim(regexp_replace(lower(public.unaccent('public.unaccent', t)), '[^a-z0-9]+', ' ', 'g')), '')
$$;
