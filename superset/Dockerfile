FROM apache/superset:4.1.1

# A hivatalos image nem tartalmaz Postgres-drivert.
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.9
USER superset
