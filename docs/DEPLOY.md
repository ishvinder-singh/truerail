# Deployment

One server with 4 GB of memory runs everything with Docker Compose. Caddy gets the TLS certificate. Only ports 80 and 443 are public.

## First start

1. Push a tag such as `v1.0.0`. GitHub Actions builds the image and pushes it to `ghcr.io`.
2. Point the domain at the server and clone the repository there.
3. Create the secrets. Compose reads `.env`, which also selects `deploy/production.yaml`.

   ```sh
   (umask 077 && deploy/new-secrets.sh pay.example.com ghcr.io/ishvinder-singh/truerail:v1.0.0 > .env)
   ```

4. Start it and create the first admin key. The key is shown once.

   ```sh
   docker compose up --detach --wait
   docker compose run --rm --no-deps migrate /usr/local/bin/truerailctl admin-key
   ```

`WEBHOOK_ENCRYPTION_KEY` decrypts the merchants' webhook secrets. Keep a copy of `.env` away from the server, because a database backup is not enough without it.

## Update

Change the tag in `.env`, then run `docker compose up --detach --wait`. Migrations run before the new version starts. Requests fail for a few seconds while the API restarts, and clients repeat them with the same idempotency key.

## Backups

`deploy/backup.sh` dumps the database, restores the dump into a scratch database and checks that its ledger balances. It fails if any step fails, and it keeps 14 days. Run it every night with cron and copy the files to another machine:

```
0 3 * * * cd /srv/truerail && deploy/backup.sh >> backup.log 2>&1
```

To restore:

```sh
docker compose stop api worker
docker compose exec -T postgres dropdb --username truerail --force truerail
docker compose exec -T postgres createdb --username truerail truerail
docker compose exec -T postgres pg_restore --username truerail --dbname truerail --exit-on-error < backups/FILE.dump
docker compose up --detach --wait
docker compose exec worker /usr/local/bin/truerailctl check-ledger
```

Payments made after the backup are missing from the restored database. The next settlement files report them as `missing_in_truerail`.

## Monitoring

Grafana, Prometheus and the simulator's controls listen on the server's loopback address. Open them through SSH:

```sh
ssh -L 3000:localhost:3000 -L 9091:localhost:9091 -L 9090:localhost:9090 SERVER
```

The Grafana user is `admin`, and the password is in `.env`. [alerts.yml](../deploy/prometheus/alerts.yml) defines the alerts. Prometheus shows them but sends no messages, because no Alertmanager is configured.
