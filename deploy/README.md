# Latch on Ubuntu 24.04

Use a **dedicated IPv4 address assigned to the host** with inbound TCP 80/443 and outbound DNS and HTTPS/WSS. Keep 8080 private. IP clients may omit TLS SNI, so Latch must be the only site on this address. Check existing listeners and wildcard sites before enabling it. Do not remove other sites or replace the global nginx configuration.

Build with `make linux ARCH=amd64` (or `arm64`) and copy only the matching binary and `deploy/` to the host. Run the following as root from the upload directory, with the binary named `server`. Start with nginx running and a Certbot installation supporting `--ip-address`, `--preferred-profile` and automatic renewal.

## 1. Start the engine

```sh
useradd --system --user-group --home-dir /var/lib/latch --no-create-home --shell /usr/sbin/nologin latch
install -d -m 0755 /opt/latch /var/www/latch-acme
install -m 0755 server /opt/latch/server
install -d -m 0700 /etc/latch
install -m 0644 deploy/latch.service /etc/systemd/system/latch.service
```

Provision `/etc/latch/provider.key` separately as `root:root`, mode `0600`, containing only the key. Never put it in shell arguments, environment variables, URLs or the upload. systemd provides a read-only copy at start; a missing or blank key fails startup. Restart `latch` after rotation.

```sh
systemd-analyze verify /etc/systemd/system/latch.service
systemctl daemon-reload
systemctl enable --now latch
curl -fsS http://127.0.0.1:8080/healthz
```

Check `/status` for `mode: live`, `stream.connected: true` and a stable `dial_errors` count. A successful health check alone does not test the provider. If REST works but socket dials time out, check DNS and TLS separately:

```sh
curl -sS -o /dev/null -w 'DNS=%{time_namelookup} TLS=%{time_appconnect}\n' https://ws.twelvedata.com/
```

A failed first resolver can add five seconds to every new connection. The socket handshake allows ten seconds including DNS, but live history has a much shorter deadline. On a host with a broken resolver, put the healthy, approved nameservers in `/etc/latch/resolv.conf` (mode `0644`) and use `systemctl edit latch` to set `BindReadOnlyPaths=/etc/latch/resolv.conf:/etc/resolv.conf` under `[Service]`. Restart Latch and verify from its mount namespace with `nsenter -t "$(systemctl show latch -p MainPID --value)" -m -- curl ...`. This leaves the host resolver and TLS verification unchanged.

## 2. Issue the IP certificate

Replace `PUBLIC_IPV4` in the assignment. Use a fresh `latch` site and certificate name. The bootstrap site serves only HTTP-01 challenges. On a freshly installed, dedicated nginx, disable the unused distribution default site after confirming it has no users. Switching from an existing wildcard listener to a specific IP may require a restart rather than a reload. Check the challenge URL externally before requesting a certificate.

```sh
IP=PUBLIC_IPV4
sed "s/PUBLIC_IPV4/$IP/g" deploy/nginx-bootstrap.conf > /etc/nginx/sites-available/latch
ln -s /etc/nginx/sites-available/latch /etc/nginx/sites-enabled/latch
nginx -t && systemctl restart nginx
certbot certonly --webroot -w /var/www/latch-acme --cert-name latch \
  --preferred-profile shortlived --ip-address "$IP"
```

## 3. Enable HTTPS and renewal

```sh
sed "s/PUBLIC_IPV4/$IP/g" deploy/nginx.conf > /etc/nginx/sites-available/latch
nginx -t && systemctl reload nginx
install -D -m 0755 deploy/latch-reload /etc/letsencrypt/renewal-hooks/deploy/latch-reload
systemctl list-timers --all '*certbot*'
certbot renew --cert-name latch --dry-run
curl -fsS "https://$IP/healthz"
curl -fsS "https://$IP/status"
```

Verify the renewal timer runs at least twice daily and monitor expiry. Keep port 80 and the webroot available. The hook tests and reloads nginx only after the `latch` certificate renews.

If Certbot has no scheduler (for example a virtual environment at `/opt/latch/acme`), install the dedicated timer below instead. Check `ExecStart` matches the installation. Do not duplicate an existing scheduler. For hosts using the service-specific DNS fix, apply the same `[Service]` drop-in to `latch-renew.service`.

```sh
install -m 0644 deploy/latch-renew.service deploy/latch-renew.timer /etc/systemd/system/
systemd-analyze verify /etc/systemd/system/latch-renew.service /etc/systemd/system/latch-renew.timer
systemctl daemon-reload
systemctl enable --now latch-renew.timer
systemctl list-timers latch-renew.timer
/opt/latch/acme/bin/certbot renew --cert-name latch --dry-run --run-deploy-hooks --no-random-sleep-on-renew
```

## Limits

- **Public demo, not private tenancy.** Anyone can read or change rules and post `/eval/ticks` without authentication. Use non-sensitive data. Site request/error logs are disabled; inspect `journalctl -u latch` for engine events.
- **4 vCPU, 8 GiB host.** The service caps CPU at four cores and memory at 7 GiB, with a 6 GiB Go soft limit. nginx accepts up to 32 MiB and waits 150 seconds between upstream reads; tighter application limits still apply.
- **Single instance.** systemd restarts after a kill with a one-second delay. Both SQLite databases and their sidecars persist in `/var/lib/latch` (mode `0700`). Monitor free disk and back up the directory with the service stopped.
