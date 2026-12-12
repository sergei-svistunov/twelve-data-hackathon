#!/usr/bin/env bash
# Usage: deploy/deploy.sh root@<ip> [domain]
# Builds the engine, installs it as a systemd service behind Caddy (automatic HTTPS) and restarts it.
# The domain defaults to <ip>.sslip.io. TD_API_KEY is copied from the local .env on the first deploy only.
set -euo pipefail

target=${1:?usage: deploy/deploy.sh root@<ip> [domain]}
host=${target#*@}
domain=${2:-$host.sslip.io}
cd "$(dirname "$0")/.."

CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o deploy/events.linux .

ssh "$target" 'command -v caddy >/dev/null || (apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq caddy sqlite3)
id events >/dev/null 2>&1 || useradd --system --home /var/lib/events --shell /usr/sbin/nologin events
install -d -m 700 /etc/events'

if ! ssh "$target" test -s /etc/events/env; then
	grep -E '^TD_API_KEY=' .env | ssh "$target" 'umask 077 && cat > /etc/events/env'
fi

scp -q deploy/events.linux "$target":/usr/local/bin/events.new
scp -q deploy/events.service "$target":/etc/systemd/system/events.service
scp -q deploy/Caddyfile "$target":/etc/caddy/Caddyfile
rm deploy/events.linux

ssh "$target" "set -e
mv /usr/local/bin/events.new /usr/local/bin/events
mkdir -p /etc/systemd/system/caddy.service.d
printf '[Service]\nEnvironment=EVENTS_DOMAIN=%s\n' '$domain' > /etc/systemd/system/caddy.service.d/domain.conf
systemctl daemon-reload
systemctl enable --now events
systemctl restart events caddy
sleep 2
systemctl is-active events caddy"

curl -fsS --retry 10 --retry-delay 3 --retry-all-errors -o /dev/null -w "https://$domain/ -> %{http_code}\n" "https://$domain/openapi.json"
