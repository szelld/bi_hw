#!/bin/bash
# Superset indítása: metaadat-migráció, admin felhasználó, alap jogosultságok, majd a webszerver.
set -e

superset db upgrade
superset fab create-admin \
    --username "${SUPERSET_ADMIN_USER:-admin}" \
    --firstname Admin --lastname User \
    --email admin@example.com \
    --password "${SUPERSET_ADMIN_PASSWORD:-admin}" || true
superset init

exec /usr/bin/run-server.sh
