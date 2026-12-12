#!/usr/bin/env bash
# Usage: deploy/deploy.sh root@<ip> <host> [sqlite|journal]
# Builds the .deb (deploy/build-deb.sh), installs it and restarts the service.
# The engine serves HTTPS for <host> itself with a Let's Encrypt certificate
# kept in /var/lib/events/certs. TD_API_KEY is copied from the local .env on the
# first deploy only. The store stays as configured unless given; switching it
# needs an empty start: WIPE=1 deletes /var/lib/events (rules, alerts, state;
# certificates are kept).
set -euo pipefail

target=${1:?usage: deploy/deploy.sh root@<ip> <host> [sqlite|journal]}
host=${2:?usage: deploy/deploy.sh root@<ip> <host> [sqlite|journal]}
store=${3:-}
case "$store" in "" | sqlite | journal) ;; *) echo "store must be sqlite or journal" >&2; exit 2 ;; esac
cd "$(dirname "$0")/.."

deb=$(deploy/build-deb.sh)
scp -q "$deb" "$target":/tmp/events.deb

ssh "$target" 'install -d -m 700 /etc/events && touch /etc/events/env && chmod 600 /etc/events/env'
if ! ssh "$target" grep -q '^TD_API_KEY=' /etc/events/env; then
	grep -E '^TD_API_KEY=' .env | ssh "$target" 'cat >> /etc/events/env'
fi

ssh "$target" "set -e
setenv() { sed -i \"/^\$1=/d\" /etc/events/env; echo \"\$1=\$2\" >> /etc/events/env; }
setenv EVENTS_HOST '$host'
if [ -n '$store' ]; then setenv EVENTS_STORE '$store'; fi
# The engine terminates TLS itself now: free ports 80/443 and drop the pre-package install.
systemctl disable --now caddy 2>/dev/null || true
rm -f /etc/systemd/system/events.service /usr/local/bin/events
if [ '${WIPE:-}' = 1 ]; then
	systemctl stop events 2>/dev/null || true
	find /var/lib/events -mindepth 1 -maxdepth 1 ! -name certs -exec rm -rf {} +
fi
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --reinstall --allow-downgrades /tmp/events.deb >/dev/null
rm /tmp/events.deb
sleep 2
systemctl is-active events
dpkg-query -W events"

curl -fsS --retry 15 --retry-delay 2 --retry-all-errors -o /dev/null -w "https://$host/ -> %{http_code}\n" "https://$host/openapi.json"
