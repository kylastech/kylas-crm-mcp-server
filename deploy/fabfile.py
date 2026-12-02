"""
Deploy the Kylas CRM MCP server.  Run from the deploy/ folder on your laptop:

    fab setup                    one-time server preparation
    fab deploy                   deploy the stage's branch (dev for qa)
    fab deploy --branch=<name>   deploy another branch
    fab rollback                 switch back to the previous release
    fab nginx                    install the nginx site (after the SSL certificate exists)
    fab status | fab logs        health, memory, logs

Every task takes --stage (default: qa).

Server layout:
    /var/www/kylas_mcp/releases/<timestamp>/   one checkout per deploy, each with its own .venv
    /var/www/kylas_mcp/shared/.env             written once by hand, linked into every release
    /var/www/kylas_mcp/current -> releases/<latest>
OAuth sessions live in /home/kylas_mcp/.local/share/fastmcp, outside the releases,
so deploys and rollbacks don't log anyone out.
"""
import getpass
import io
import shlex
import time
from datetime import datetime, timezone
from pathlib import Path

# pyrefly: ignore[missing-import]
from fabric import Connection, task
# pyrefly: ignore[missing-import]
from invoke.exceptions import Exit
# pyrefly: ignore[missing-import]
from paramiko.ssh_exception import (AuthenticationException, PasswordRequiredException,
                                    SSHException)

import config as cfg

TEMPLATES = Path(__file__).parent / "templates"

RELEASES = f"{cfg.APP_DIR}/releases"
SHARED = f"{cfg.APP_DIR}/shared"
CURRENT = f"{cfg.APP_DIR}/current"
LOCK = f"{cfg.APP_DIR}/.deploy.lock"

APP_HOME = f"/home/{cfg.APP_USER}"
UV = f"{APP_HOME}/.local/bin/uv"

NGINX_SITE = "kylas_mcp"


# ───────────────────────────── helpers ─────────────────────────────

def _connect(stage):
    """Open an SSH connection to the stage's server.

    Works for anyone with SSH access: if their key has a passphrase and no
    ssh-agent holds it, we ask for the passphrase once, the same way `ssh` does.
    """
    if stage not in cfg.STAGES:
        raise Exit(f"Unknown stage '{stage}'. Known: {', '.join(cfg.STAGES)}")
    s = cfg.STAGES[stage]
    target = f"{s['user']}@{s['host']}"
    rejected = (f"The server rejected your SSH key. Ask DevOps to add your public key "
                f"(e.g. ~/.ssh/id_ed25519.pub) to {target}.")

    conn = Connection(host=s["host"], user=s["user"])
    try:
        conn.open()
    except PasswordRequiredException:
        passphrase = getpass.getpass(f"Passphrase for your SSH key ({target}): ")
        conn = Connection(host=s["host"], user=s["user"],
                          connect_kwargs={"passphrase": passphrase})
        try:
            conn.open()
        except AuthenticationException:
            raise Exit(rejected)
        except SSHException:
            # paramiko reports a wrong passphrase as "Invalid key"
            raise Exit("Wrong SSH key passphrase.")
    except AuthenticationException:
        raise Exit(rejected)
    return conn, s


def _step(message):
    print(f"\n==> {message}", flush=True)


def _as_app(conn, command, **kwargs):
    """Run a command on the server as the app user (we are logged in as root).

    Starts in the app user's home folder: our SSH session sits in /root, which
    the app user can't read (uv, for one, looks for config files in the current folder).
    """
    return conn.run(f"sudo -u {cfg.APP_USER} -H bash -c {shlex.quote('cd ~ && ' + command)}", **kwargs)


def _render(template_name, s):
    """Read a template and fill in the {{PLACEHOLDERS}}."""
    text = (TEMPLATES / template_name).read_text()
    values = {
        "APP_USER": cfg.APP_USER,
        "APP_DIR": cfg.APP_DIR,
        "MCP_PORT": str(cfg.MCP_PORT),
        "MEMORY_MAX_MB": str(cfg.MEMORY_MAX_MB),
        "SERVER_NAME": s["server_name"],
    }
    for key, value in values.items():
        text = text.replace("{{" + key + "}}", value)
    return text


def _switch_current(conn, release_path):
    """Point `current` at a release, atomically (no moment where it's missing)."""
    conn.run(f"ln -sfn {release_path} {CURRENT}.new && mv -Tf {CURRENT}.new {CURRENT}")


def _http_code(conn):
    """HTTP status the server gives for /mcp on localhost, or '000' when nothing answers."""
    r = conn.run(f"curl -s -o /dev/null -m 5 -w '%{{http_code}}' http://127.0.0.1:{cfg.MCP_PORT}/mcp",
                 warn=True, hide=True)
    return r.stdout.strip() or "000"


def _healthy(conn, attempts=15, delay=2):
    """Wait up to ~30s for the service to be active and answering HTTP.

    There is no /health route: any HTTP reply on /mcp (401 with OAuth on,
    406/405 without) means the process is up; '000' means nothing is listening.
    """
    for _ in range(attempts):
        active = conn.run(f"systemctl is-active --quiet {cfg.SERVICE}", warn=True, hide=True).ok
        if active and _http_code(conn) != "000":
            return True
        time.sleep(delay)
    return False


def _current_release(conn):
    """Full path of the release `current` points to, or None on the first deploy."""
    r = conn.run(f"test -L {CURRENT} && readlink -f {CURRENT}", warn=True, hide=True)
    return r.stdout.strip() if r.ok else None


# ───────────────────────────── tasks ─────────────────────────────

@task
def setup(c, stage="qa"):
    """One-time: app user, folders, uv + Python 3.11, systemd unit."""
    conn, s = _connect(stage)

    _step("App user and folders")
    conn.run(f"id -u {cfg.APP_USER} >/dev/null 2>&1 || adduser --disabled-password --gecos '' {cfg.APP_USER}")
    conn.run(f"mkdir -p {RELEASES} {SHARED}")
    conn.run(f"chown {cfg.APP_USER}:{cfg.APP_USER} {cfg.APP_DIR} {RELEASES} {SHARED}")

    _step(f"uv and Python {cfg.PYTHON_VERSION}")
    _as_app(conn, f"test -x {UV} || (curl -LsSf https://astral.sh/uv/install.sh | sh)")
    _as_app(conn, f"{UV} python install {cfg.PYTHON_VERSION}")

    _step("systemd unit")
    conn.put(io.StringIO(_render("kylas_mcp.service", s)), f"/etc/systemd/system/{cfg.SERVICE}.service")
    conn.run("systemctl daemon-reload")
    conn.run(f"systemctl enable {cfg.SERVICE}")

    if conn.run(f"test -f {SHARED}/.env", warn=True, hide=True).failed:
        print(f"\n!! {SHARED}/.env does not exist yet. Create it from deploy/env.qa.example before the first deploy:")
        print(f"   owner {cfg.APP_USER}, chmod 600.")
    print("\nSetup done.")


@task
def deploy(c, stage="qa", branch=None):
    """Deploy a new release. Rolls back automatically if the health check fails."""
    conn, s = _connect(stage)
    branch = branch or s["branch"]
    release = f"{RELEASES}/{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"

    # mkdir is atomic: it fails if the lock already exists → no two deploys at once
    if conn.run(f"mkdir {LOCK}", warn=True, hide=True).failed:
        raise Exit(f"Another deploy is running. If you're sure none is: ssh in and run  rm -rf {LOCK}")
    try:
        _deploy(conn, branch, release)
    finally:
        conn.run(f"rm -rf {LOCK}", hide=True)


def _deploy(conn, branch, release):
    if conn.run(f"test -f {SHARED}/.env", warn=True, hide=True).failed:
        raise Exit(f"{SHARED}/.env is missing. Create it first from deploy/env.qa.example.")
    if conn.run(f"test -x {UV}", warn=True, hide=True).failed:
        raise Exit("uv is not installed for the app user. Run  fab setup  first.")

    previous = _current_release(conn)

    # ── Build the new release next to the running one. Nothing live changes yet. ──
    try:
        _step(f"Clone '{branch}' into {release}")
        conn.run(f"git clone --quiet --depth 1 --branch {shlex.quote(branch)} {cfg.REPO} {release}")
        conn.run(f"git -C {release} rev-parse --short HEAD > {release}/REVISION")
        conn.run(f"ln -s {SHARED}/.env {release}/.env")
        conn.run(f"chown -R {cfg.APP_USER}:{cfg.APP_USER} {release}")

        _step(f"Python {cfg.PYTHON_VERSION} virtualenv and packages")
        venv_python = f"{release}/.venv/bin/python"
        _as_app(conn, f"{UV} venv --quiet --python {cfg.PYTHON_VERSION} {release}/.venv")
        _as_app(conn, f"{UV} pip install --quiet --python {venv_python} -r {release}/requirements.txt")
        # Install the project itself (no deps: requirements.txt already pinned them)
        # so importlib.metadata reports the real version instead of 'unknown'.
        _as_app(conn, f"{UV} pip install --quiet --python {venv_python} --no-deps {release}")

        _step("Import check")
        _as_app(conn, f"cd {release} && {venv_python} -c 'import main'")
    except BaseException:
        print(f"\n!! Deploy failed before going live. Removing {release}; the running version is unchanged.")
        conn.run(f"rm -rf {release}", warn=True)
        raise

    # ── Go live ──
    _step("Switch `current` to the new release and restart")
    _switch_current(conn, release)
    conn.run(f"systemctl restart {cfg.SERVICE}")

    _step("Health check")
    if not _healthy(conn):
        if previous:
            print("!! Health check failed: switching back to the previous release.")
            _switch_current(conn, previous)
            conn.run(f"systemctl restart {cfg.SERVICE}")
        conn.run(f"rm -rf {release}", warn=True)
        raise Exit("Deploy failed. See why with:  fab logs")

    _step(f"Keep the newest {cfg.KEEP_RELEASES} releases")
    conn.run(f"cd {RELEASES} && ls -1 | sort -r | tail -n +{cfg.KEEP_RELEASES + 1} | xargs -r rm -rf")

    revision = conn.run(f"cat {CURRENT}/REVISION", hide=True).stdout.strip()
    print(f"\n✔ Deployed {branch} @ {revision}  ({release})")


@task
def rollback(c, stage="qa"):
    """Switch back to the release before the current one."""
    conn, _ = _connect(stage)
    releases = sorted(conn.run(f"ls -1 {RELEASES}", hide=True).stdout.split())
    current = Path(_current_release(conn) or "").name
    if current not in releases or releases.index(current) == 0:
        raise Exit("There is no older release to roll back to.")
    target = releases[releases.index(current) - 1]

    _step(f"Rolling back {current} → {target}")
    _switch_current(conn, f"{RELEASES}/{target}")
    conn.run(f"systemctl restart {cfg.SERVICE}")
    if not _healthy(conn):
        raise Exit("The rolled-back release is not healthy either. See:  fab logs")
    print(f"\n✔ Now running {target}")


@task
def nginx(c, stage="qa"):
    """Install our own nginx site file (never touches the shared 'default' file)."""
    conn, s = _connect(stage)
    cert = f"/etc/letsencrypt/live/{s['server_name']}/fullchain.pem"
    if conn.run(f"test -f {cert}", warn=True, hide=True).failed:
        raise Exit(f"No SSL certificate yet. On the server run:\n"
                   f"  certbot certonly --webroot -w /var/www/html -d {s['server_name']}")

    conn.put(io.StringIO(_render("nginx_kylas_mcp.conf", s)), f"/etc/nginx/sites-available/{NGINX_SITE}")
    conn.run(f"ln -sfn /etc/nginx/sites-available/{NGINX_SITE} /etc/nginx/sites-enabled/{NGINX_SITE}")
    if conn.run("nginx -t", warn=True).failed:
        conn.run(f"rm -f /etc/nginx/sites-enabled/{NGINX_SITE}")
        raise Exit("nginx -t failed: our site was disabled again and nginx was NOT reloaded.")
    conn.run("systemctl reload nginx")
    print(f"\n✔ https://{s['server_name']}/mcp is live")


@task
def status(c, stage="qa"):
    """Current release, service state and memory, server memory, HTTP check."""
    conn, _ = _connect(stage)
    conn.run(f"echo \"release: $(readlink -f {CURRENT})  revision: $(cat {CURRENT}/REVISION 2>/dev/null)\"", warn=True)
    conn.run(f"systemctl status {cfg.SERVICE} --no-pager --lines=0 | grep -E '●|Active:|Memory:'", warn=True)
    conn.run("free -m")
    print(f"GET /mcp on 127.0.0.1:{cfg.MCP_PORT} → HTTP {_http_code(conn)}  (000 = not answering)")


@task
def logs(c, stage="qa", lines=100):
    """Follow the service logs (Ctrl+C to stop)."""
    conn, _ = _connect(stage)
    conn.run(f"journalctl -u {cfg.SERVICE} -n {lines} -f", pty=True)
