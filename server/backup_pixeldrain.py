import sqlite3
import base64
import json
import logging
import ssl
import urllib.request
import certifi
from datetime import datetime, timezone, timedelta
from pathlib import Path

API_KEY    = "1fdc8965-e049-4e9f-9650-0caa7afe62a6"
_HERE      = Path(__file__).parent
DB_PATH    = _HERE / "calls.db"
LOG_PATH   = _HERE / "backup_pixeldrain.log"
STATE_PATH = _HERE / "backup_state.json"
SPAIN_TZ   = timezone(timedelta(hours=1))
SSL_CTX    = ssl.create_default_context(cafile=certifi.where())

# Tablas rastreadas por id (solo filas nuevas)
INCR_TABLES = ["calls", "accounting", "clients", "abonos"]
# Tablas pequeñas: snapshot completo siempre (pueden tener edits)
SNAP_TABLES = ["devices", "configs"]

logging.basicConfig(
    filename=LOG_PATH,
    level=logging.INFO,
    format="%(asctime)s  %(levelname)s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


# ── Estado ──────────────────────────────────────────────────────────────────

def load_state() -> dict:
    return json.loads(STATE_PATH.read_text()) if STATE_PATH.exists() else {}

def save_state(state: dict):
    STATE_PATH.write_text(json.dumps(state, indent=2))

def snapshot_state(src_conn: sqlite3.Connection) -> dict:
    """Captura los MAX(id) actuales de todas las tablas incrementales."""
    state = {}
    for table in INCR_TABLES:
        row = src_conn.execute(f"SELECT COALESCE(MAX(id), 0) FROM {table}").fetchone()
        state[f"{table}_last_id"] = row[0]
    return state


# ── Creación de backups ──────────────────────────────────────────────────────

def full_backup(src: Path) -> Path:
    """Copia completa usando la API de backup de SQLite (sin bloquear producción)."""
    tmp = src.parent / "_full_tmp.db"
    sc = sqlite3.connect(str(src))
    dc = sqlite3.connect(str(tmp))
    sc.backup(dc)
    sc.close()
    dc.close()
    return tmp

def incremental_backup(src: Path, state: dict) -> tuple:
    """
    Crea un SQLite con solo las filas nuevas desde el último backup.
    Devuelve (ruta_tmp, nuevo_estado).
    """
    sc = sqlite3.connect(str(src))
    sc.row_factory = sqlite3.Row

    tmp = src.parent / "_incr_tmp.db"
    dc = sqlite3.connect(str(tmp))

    new_state = {}

    for table in INCR_TABLES:
        last_id = state.get(f"{table}_last_id", 0)

        schema = sc.execute(
            f"SELECT sql FROM sqlite_master WHERE type='table' AND name='{table}'"
        ).fetchone()
        if not schema:
            continue

        dc.execute(schema[0])
        rows = sc.execute(f"SELECT * FROM {table} WHERE id > ?", (last_id,)).fetchall()
        if rows:
            placeholders = ",".join(["?"] * len(rows[0]))
            dc.executemany(
                f"INSERT INTO {table} VALUES ({placeholders})",
                [tuple(r) for r in rows],
            )

        max_id = sc.execute(f"SELECT COALESCE(MAX(id), 0) FROM {table}").fetchone()[0]
        new_state[f"{table}_last_id"] = max_id
        logging.info(f"  {table}: {len(rows)} filas nuevas (last_id {last_id} → {max_id})")

    for table in SNAP_TABLES:
        schema = sc.execute(
            f"SELECT sql FROM sqlite_master WHERE type='table' AND name='{table}'"
        ).fetchone()
        if not schema:
            continue
        dc.execute(schema[0])
        rows = sc.execute(f"SELECT * FROM {table}").fetchall()
        if rows:
            placeholders = ",".join(["?"] * len(rows[0]))
            dc.executemany(
                f"INSERT INTO {table} VALUES ({placeholders})",
                [tuple(r) for r in rows],
            )
        logging.info(f"  {table}: snapshot completo ({len(rows)} filas)")

    dc.commit()
    sc.close()
    dc.close()
    return tmp, new_state


# ── Upload ───────────────────────────────────────────────────────────────────

def build_multipart(file_path: Path, filename: str):
    boundary = "----PDBoundary7843921"
    with open(file_path, "rb") as f:
        data = f.read()
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        f"Content-Type: application/octet-stream\r\n\r\n"
    ).encode() + data + f"\r\n--{boundary}--\r\n".encode()
    return body, f"multipart/form-data; boundary={boundary}"

def upload(file_path: Path, filename: str) -> str:
    credentials = base64.b64encode(f":{API_KEY}".encode()).decode()
    body, content_type = build_multipart(file_path, filename)
    req = urllib.request.Request(
        "https://pixeldrain.com/api/file",
        data=body,
        method="POST",
        headers={
            "Authorization": f"Basic {credentials}",
            "Content-Type": content_type,
        },
    )
    with urllib.request.urlopen(req, timeout=120, context=SSL_CTX) as resp:
        result = json.loads(resp.read())
    if not result.get("success"):
        raise RuntimeError(f"Pixeldrain rechazó el archivo: {result}")
    return result["id"]


# ── Main ─────────────────────────────────────────────────────────────────────

def main():
    now      = datetime.now(SPAIN_TZ)
    date_str = now.strftime("%Y-%m-%d")
    state    = load_state()

    # Primera ejecución o domingo → backup completo
    do_full  = (not state) or (now.weekday() == 6)
    btype    = "full" if do_full else "incr"
    filename = f"autocall-{btype}-{date_str}.db"

    logging.info(f"=== Backup {btype.upper()} iniciado: {filename} ===")
    tmp = None
    try:
        if do_full:
            tmp = full_backup(DB_PATH)
            sc  = sqlite3.connect(str(DB_PATH))
            new_state = snapshot_state(sc)
            sc.close()
            logging.info(f"  Backup completo — estado inicial: {new_state}")
        else:
            tmp, new_state = incremental_backup(DB_PATH, state)

        size_kb  = tmp.stat().st_size // 1024
        logging.info(f"  Tamaño: {size_kb} KB")

        file_id  = upload(tmp, filename)
        logging.info(f"  OK — https://pixeldrain.com/u/{file_id}")

        save_state(new_state)

    except Exception as exc:
        logging.error(f"FALLO: {exc}")
    finally:
        if tmp and tmp.exists():
            tmp.unlink()

if __name__ == "__main__":
    main()
