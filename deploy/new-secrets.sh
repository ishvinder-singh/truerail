#!/bin/sh
# Prints a .env file with new secrets.
set -eu
[ $# -eq 2 ] || { echo "usage: $0 <domain> <image>" >&2; exit 1; }
cat <<EOF
COMPOSE_FILE=compose.yaml:deploy/production.yaml
DOMAIN=$1
TRUERAIL_IMAGE=$2
POSTGRES_PASSWORD=$(openssl rand -hex 32)
APP_DB_PASSWORD=$(openssl rand -hex 32)
SIMULATOR_API_KEY=$(openssl rand -hex 32)
PROVIDER_WEBHOOK_SECRET=$(openssl rand -hex 32)
WEBHOOK_ENCRYPTION_KEY=$(openssl rand -base64 32)
GRAFANA_PASSWORD=$(openssl rand -hex 16)
EOF
