"""
AutoCall Backup — Linux compatible
Ejecuta un backup incremental/full de calls.db a Pixeldrain.
Diseñado para ser lanzado por systemd timer a medianoche.
"""
import sys
import time
import sqlite3
import base64
import json
import logging
import ssl
import urllib.request
import certifi
from datetime import datetime, timezone, timedelta
from pathlib import Path

# ── Config ────────────────────────────────────────────────────────────────────

API_KEY    = "1fdc8965-e049-4e9f-9650-0caa7afe62a6"
_HERE      = Path(__file__).parent
DB_PATH    = _HERE / "calls.db"
LOG_PATH   = _HERE / "backup.log"
STATE_PATH = _HERE / "backup_state.json"
SPAIN_TZ   = timezone(timedelta(hours=1))
SSL_CTX    = ssl.create_default_context(cafile=certifi.where())

INCR_TABLES = ["calls", "accounting", "clients", "abonos"]
SNAP_TABLES = ["devices", "configs"]


# ── Logging ───────────────────────────────────────────────────────────────────

class _SpainFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        ct = datetime.fromtimestamp(record.created, tz=SPAIN_TZ)
        return ct.strftime(datefmt or "%Y-%m-%d %H:%M:%S")

def get_logger():
    logger = logging.getLogger("autocall_backup")
    if not logger.handlers:
        h = logging.FileHandler(LOG_PATH, encoding="utf-8")
        h.setFormatter(_SpainFormatter(
            "%(asctime)s  %(levelname)s  %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        ))
        sh = logging.StreamHandler(sys.stdout)
        sh.setFormatter(_SpainFormatter("%(asctime)s  %(levelname)s  %(message)s"))
        logger.addHandler(h)
        logger.addHandler(sh)
        logger.setLevel(logging.INFO)
    return logger


# ── Estado ────────────────────────────────────────────────────────────────────

def load_state():
    return json.loads(STATE_PATH.read_text()) if STATE_PATH.exists() else {}

def save_state(state):
    STATE_PATH.write_text(json.dumps(state, indent=2))

def snapshot_state(conn):
    state = {}
    for t in INCR_TABLES:
        state[f"{t}_last_id"] = conn.execute(
            f"SELECT COALESCE(MAX(id),0) FROM {t}"
        ).fetchone()[0]
    return state


# ── Backups ───────────────────────────────────────────────────────────────────

def full_backup():
    tmp = DB_PATH.parent / "_full_tmp.db"
    sc  = sqlite3.connect(str(DB_PATH))
    dc  = sqlite3.connect(str(tmp))
    sc.backup(dc)
    sc.close(); dc.close()
    return tmp

def incremental_backup(state):
    sc  = sqlite3.connect(str(DB_PATH))
    sc.row_factory = sqlite3.Row
    tmp = DB_PATH.parent / "_incr_tmp.db"
    dc  = sqlite3.connect(str(tmp))
    log = get_logger()
    new_state = {}

    for table in INCR_TABLES:
        last_id = state.get(f"{table}_last_id", 0)
        schema  = sc.execute(
            f"SELECT sql FROM sqlite_master WHERE type='table' AND name='{table}'"
        ).fetchone()
        if not schema:
            continue
        dc.execute(schema[0])
        rows = sc.execute(f"SELECT * FROM {table} WHERE id > ?", (last_id,)).fetchall()
        if rows:
            ph = ",".join(["?"] * len(rows[0]))
            dc.executemany(f"INSERT INTO {table} VALUES ({ph})", [tuple(r) for r in rows])
        max_id = sc.execute(f"SELECT COALESCE(MAX(id),0) FROM {table}").fetchone()[0]
        new_state[f"{table}_last_id"] = max_id
        log.info(f"  {table}: {len(rows)} filas nuevas (id {last_id}→{max_id})")

    for table in SNAP_TABLES:
        schema = sc.execute(
            f"SELECT sql FROM sqlite_master WHERE type='table' AND name='{table}'"
        ).fetchone()
        if not schema:
            continue
        dc.execute(schema[0])
        rows = sc.execute(f"SELECT * FROM {table}").fetchall()
        if rows:
            ph = ",".join(["?"] * len(rows[0]))
            dc.executemany(f"INSERT INTO {table} VALUES ({ph})", [tuple(r) for r in rows])
        log.info(f"  {table}: snapshot ({len(rows)} filas)")

    dc.commit(); sc.close(); dc.close()
    return tmp, new_state


# ── Upload ────────────────────────────────────────────────────────────────────

def upload(file_path, filename):
    creds    = base64.b64encode(f":{API_KEY}".encode()).decode()
    boundary = "----PDBoundary7843921"
    with open(file_path, "rb") as f:
        data = f.read()
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        f"Content-Type: application/octet-stream\r\n\r\n"
    ).encode() + data + f"\r\n--{boundary}--\r\n".encode()

    req = urllib.request.Request(
        "https://pixeldrain.com/api/file",
        data=body,
        method="POST",
        headers={
            "Authorization": f"Basic {creds}",
            "Content-Type":  f"multipart/form-data; boundary={boundary}",
        },
    )
    with urllib.request.urlopen(req, timeout=120, context=SSL_CTX) as resp:
        result = json.loads(resp.read())
    if not result.get("success"):
        raise RuntimeError(f"Pixeldrain error: {result}")
    return result["id"]


# ── Main ──────────────────────────────────────────────────────────────────────

def run_backup():
    log      = get_logger()
    now      = datetime.now(SPAIN_TZ)
    date_str = now.strftime("%Y-%m-%d")
    state    = load_state()

    do_full  = (not state) or (now.weekday() == 6)   # primer uso o domingo
    btype    = "full" if do_full else "incr"
    filename = f"autocall-{btype}-{date_str}.db"

    log.info(f"=== Backup {btype.upper()}: {filename} ===")
    tmp = None
    try:
        if do_full:
            tmp = full_backup()
            sc  = sqlite3.connect(str(DB_PATH))
            new_state = snapshot_state(sc)
            sc.close()
        else:
            tmp, new_state = incremental_backup(state)

        size_kb = tmp.stat().st_size // 1024
        file_id = upload(tmp, filename)
        log.info(f"  {size_kb} KB → https://pixeldrain.com/u/{file_id}")
        save_state(new_state)

    except Exception as exc:
        log.error(f"FALLO: {exc}")
        sys.exit(1)
    finally:
        if tmp and tmp.exists():
            tmp.unlink()


if __name__ == "__main__":
    run_backup()
