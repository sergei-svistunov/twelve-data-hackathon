#!/usr/bin/env bash
# Usage: deploy/build-deb.sh   -> prints the path of dist/events_<version>_amd64.deb
# A static linux/amd64 build packaged with its systemd unit and system user.
set -euo pipefail
cd "$(dirname "$0")/.."

version="0.$(git log -1 --format=%cd --date=format-local:%Y%m%d%H%M%S)+g$(git rev-parse --short HEAD)"
if [ -n "$(git status --porcelain -- . ':!dist')" ]; then
	version="$version.dirty$(date -u +%H%M%S)"
fi
root=$(mktemp -d)
chmod 755 "$root"
trap 'rm -rf "$root"' EXIT

install -d "$root/DEBIAN" "$root/usr/bin" "$root/usr/lib/systemd/system" "$root/usr/lib/sysusers.d"
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags=-s -o "$root/usr/bin/events" .
install -m 644 deploy/deb/events.service "$root/usr/lib/systemd/system/events.service"
install -m 644 deploy/deb/events.sysusers "$root/usr/lib/sysusers.d/events.conf"
install -m 755 deploy/deb/postinst deploy/deb/prerm deploy/deb/postrm "$root/DEBIAN/"
cat > "$root/DEBIAN/control" <<CONTROL
Package: events
Version: $version
Architecture: amd64
Maintainer: TwelveDataHackathon <noreply@localhost>
Depends: systemd
Recommends: sqlite3
Section: net
Priority: optional
Description: Twelve Data alert engine
 Rule-based price, indicator, daily and news alerts over the Twelve Data feed,
 served over HTTPS with a built-in Let's Encrypt certificate.
CONTROL

mkdir -p dist
out="dist/events_${version}_amd64.deb"
fakeroot dpkg-deb --build -Zxz "$root" "$out" >/dev/null
echo "$out"
