#!/usr/bin/env bash
# One-time host hardening and tuning for a Debian 13 server; safe to re-run.
# Usage: ssh root@<ip> 'bash -s' < deploy/host-setup.sh   (then reboot once for the kernel command line)
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

apt-get update -qq
apt-get -qq -o Dpkg::Options::=--force-confdef -o Dpkg::Options::=--force-confold full-upgrade -y
apt-get install -y -qq ufw fail2ban python3-systemd linux-cpupower
apt-get autoremove -y -qq

# Firewall: only SSH and the engine's HTTP (ACME challenges, redirect) and HTTPS; 443/udp is left open for HTTP/3. pprof listens on loopback.
ufw default deny incoming
ufw default allow outgoing
ufw allow 22/tcp comment ssh
ufw allow 80/tcp comment http
ufw allow 443/tcp comment https
ufw allow 443/udp comment http3
ufw --force enable

cat > /etc/ssh/sshd_config.d/10-hardening.conf <<'EOF'
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin prohibit-password
EOF
sshd -t && systemctl reload ssh

cat > /etc/fail2ban/jail.local <<'EOF'
[DEFAULT]
backend = systemd
banaction = nftables-multiport
banaction_allports = nftables-allports
bantime = 1h
bantime.increment = true
findtime = 10m
maxretry = 5

[sshd]
enabled = true
mode = aggressive

[recidive]
enabled = true
backend = auto
logpath = /var/log/fail2ban.log
bantime = 1w
EOF
systemctl enable -q fail2ban
systemctl restart fail2ban

cat > /etc/sysctl.d/90-events.conf <<'EOF'
# Feed and API latency: BBR with fair queueing, no cwnd reset on idle keep-alive/WebSocket connections,
# small unsent queue so writes are not buffered behind bulk data.
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr
net.ipv4.tcp_slow_start_after_idle = 0
net.ipv4.tcp_notsent_lowat = 16384
net.ipv4.tcp_fastopen = 3
net.ipv4.tcp_mtu_probing = 1
# Bursts of connections from load tests.
net.core.somaxconn = 8192
net.ipv4.tcp_max_syn_backlog = 8192
net.core.netdev_max_backlog = 16384
net.ipv4.ip_local_port_range = 10240 65535
net.ipv4.tcp_fin_timeout = 15
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.ipv4.tcp_rmem = 4096 131072 16777216
net.ipv4.tcp_wmem = 4096 65536 16777216
# 64 GB RAM: keep the engine's heap out of swap.
vm.swappiness = 1
kernel.sched_autogroup_enabled = 0
EOF
sysctl -q --system

# Max frequency without ramp-up delay on the tick path.
cat > /etc/systemd/system/cpu-performance.service <<'EOF'
[Unit]
Description=CPU frequency governor: performance

[Service]
Type=oneshot
ExecStart=/usr/bin/cpupower frequency-set -g performance
RemainAfterExit=yes

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable -q --now cpu-performance

# SSDs: no I/O scheduler; the engine's writes are small fsync'd SQLite commits.
echo 'ACTION=="add|change", KERNEL=="sd[a-z]", ATTR{queue/rotational}=="0", ATTR{queue/scheduler}="none"' > /etc/udev/rules.d/60-ssd-scheduler.rules
udevadm control --reload
udevadm trigger --subsystem-match=block --action=change

# Shallow C-states: deep sleep exit latency (~100 µs on Skylake) shows up on the first tick after idle.
if ! grep -q 'intel_idle.max_cstate' /etc/default/grub; then
	sed -i 's/^GRUB_CMDLINE_LINUX_DEFAULT="\(.*\)"/GRUB_CMDLINE_LINUX_DEFAULT="\1 intel_idle.max_cstate=1 processor.max_cstate=1"/' /etc/default/grub
	update-grub 2>/dev/null
fi

# Scanners hammer the public URL; cap the journal.
mkdir -p /etc/systemd/journald.conf.d
printf '[Journal]\nSystemMaxUse=2G\n' > /etc/systemd/journald.conf.d/size.conf
systemctl restart systemd-journald
