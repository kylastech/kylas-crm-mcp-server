# QA deployment (Fabric)

Deploys the MCP server to the shared marketplace QA server (`159.65.158.48`) as a
systemd service behind nginx at **https://qa.mcp.sling-dev.com/mcp**. The same
pattern as `data-enrichment/deploy`. No Docker.

```
Claude / Cursor ──https──▶ nginx :443  qa.mcp.sling-dev.com
                              └── /  ──▶ 127.0.0.1:8020  kylas_mcp.service (python main.py)
                                              └──▶ https://api-qa.sling-dev.com
```

## Before the first deploy

| What | From |
|---|---|
| Your SSH key on `root@159.65.158.48` | DevOps |
| DNS A record `qa.mcp.sling-dev.com` → `159.65.158.48` | DevOps |
| Server can `git clone git@github.com:kylastech/kylas-crm-mcp-server.git` as root | Repo admin |
| Kylas **QA** marketplace app client ID + secret | Marketplace admin |

## Install Fabric (once, on your laptop)

```bash
cd deploy
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
```

## First deploy

```bash
fab setup                       # 1. app user, folders, uv + Python 3.11, systemd unit

# 2. On the server, create the env file from deploy/env.qa.example
ssh root@159.65.158.48
nano /var/www/kylas_mcp/shared/.env
chown kylas_mcp:kylas_mcp /var/www/kylas_mcp/shared/.env && chmod 600 /var/www/kylas_mcp/shared/.env
exit

fab deploy                      # 3. clone dev, build venv, start, health check

# 4. On the server, get the certificate (needs the DNS record)
ssh root@159.65.158.48 certbot certonly --webroot -w /var/www/html -d qa.mcp.sling-dev.com

fab nginx                       # 5. install our nginx site (runs nginx -t first)
```

6. Kylas QA marketplace app → redirect URI `https://qa.mcp.sling-dev.com/auth/callback`.
7. Verify: `curl -s https://qa.mcp.sling-dev.com/.well-known/oauth-authorization-server` returns JSON,
   then add `https://qa.mcp.sling-dev.com/mcp` as a custom connector in Claude and call `get_current_user`.

## Every later deploy

Push to `dev`, then:

```bash
fab deploy                      # or: fab deploy --branch=feature/xyz
```

| Command | Does |
|---|---|
| `fab deploy` | New release in `releases/<timestamp>` with its own `.venv`; switches `current`, restarts, health-checks; **auto-rolls back** on failure |
| `fab rollback` | Back to the previous release |
| `fab status` | Release + revision, service state/memory, server memory, HTTP check |
| `fab logs` | Follow `journalctl -u kylas_mcp` |
| `fab nginx` | Re-install the nginx site (after editing the template) |
| `fab setup` | Re-install the systemd unit (after editing the template), safe to re-run |

## Notes

- **One process only.** OAuth sessions live on disk in `/home/kylas_mcp/.local/share/fastmcp`.
  Don't delete it (everyone has to log in again) and don't add workers/replicas.
- `MCP_TRANSPORT`, `MCP_HOST=127.0.0.1` and `MCP_PORT=8020` come from the systemd unit, not `.env`.
- The service is capped at 500 MB (`MemoryMax`), so on this memory-starved shared server the kernel
  kills this service, not a neighbour.
- Never edit `/etc/nginx/sites-enabled/default`; `fab nginx` only touches its own `kylas_mcp` site.
