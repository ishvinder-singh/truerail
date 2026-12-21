#!/bin/sh
# Backs up the database, restores the copy into a scratch database and checks its
# ledger. Only a copy that passes gets its final name. Keeps 14 days.
set -eu
cd "$(dirname "$0")/.."
directory=${BACKUP_DIRECTORY:-backups}
file=$directory/truerail-$(date -u +%Y%m%dT%H%M%SZ).dump
umask 077
mkdir -p "$directory"

database() { docker compose exec -T postgres "$@"; }
clean() {
	database dropdb --username truerail --if-exists --force restore_check
	rm -f "$file.unchecked"
}
trap clean EXIT

database pg_dump --username truerail --format custom truerail > "$file.unchecked"
database dropdb --username truerail --if-exists --force restore_check
database createdb --username truerail restore_check
database pg_restore --username truerail --dbname restore_check --exit-on-error < "$file.unchecked"
docker compose exec -T worker /usr/local/bin/truerailctl check-ledger restore_check
mv "$file.unchecked" "$file"

find "$directory" -name 'truerail-*.dump' -mtime +14 -delete
echo "$file"
