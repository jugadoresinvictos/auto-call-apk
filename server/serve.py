import sqlite3, secrets, mimetypes, time, asyncio, csv, io
import json as _json
from datetime import datetime, timedelta
from collections import defaultdict
from pathlib import Path
from datetime import timezone
SPAIN_TZ = timezone(timedelta(hours=1))  # CET = UTC+1 (Spain winter); change to hours=2 in summer
from fastapi import FastAPI, Request, Form, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, StreamingResponse, RedirectResponse, Response, JSONResponse
import uvicorn

ROOT       = Path(r"C:\apk-server")
DB_PATH    = ROOT / "calls.db"
ADMIN_USER = "Jugador"
ADMIN_PASS = "@123Undostres"
COOKIE     = "ac_session"
SESSION_TTL = 3600 * 8   # 8 horas

app = FastAPI()
sse_queues: set = set()
notify_queues: set = set()          # long-poll queues para el panel admin

# Colas SSE por código (Device B escucha aquí; Device A publica vía POST /call)
call_queues: dict = defaultdict(list)

# Buffer de llamadas perdidas: {code: [(number, timestamp), ...]}
# Si Device B estaba desconectado, se entregan al reconectar (máx 2 min de antigüedad).
pending_calls: dict = defaultdict(list)
PENDING_MAX_AGE  = 300   # segundos — no entregar pendientes más viejos
PENDING_MAX_SIZE = 10    # máximo pendientes por código

async def broadcast_event(event_type: str, data: dict):
    msg = f"event: {event_type}\ndata: {_json.dumps(data)}\n\n"
    # Notificar long-poll del panel en tiempo real
    if event_type == "call_added":
        for q in list(notify_queues):
            try:
                q.put_nowait(True)
            except Exception:
                notify_queues.discard(q)
    for q in list(sse_queues):
        try:
            q.put_nowait(msg)
        except Exception:
            sse_queues.discard(q)

# ── BD ─────────────────────────────────────────────────────────────────────────

def db():
    conn = sqlite3.connect(str(DB_PATH), timeout=10)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with db() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("""CREATE TABLE IF NOT EXISTS calls(
            id       INTEGER PRIMARY KEY AUTOINCREMENT,
            ts       TEXT NOT NULL,
            number   TEXT NOT NULL,
            code     TEXT NOT NULL DEFAULT '',
            duration TEXT NOT NULL DEFAULT '',
            note     TEXT NOT NULL DEFAULT '')""")
        # migración: añadir columnas si no existen
        for col, typ in [("duration","TEXT"), ("note","TEXT")]:
            try:
                c.execute(f"ALTER TABLE calls ADD COLUMN {col} {typ} NOT NULL DEFAULT ''")
            except Exception:
                pass
        c.execute("""CREATE TABLE IF NOT EXISTS devices(
            code TEXT PRIMARY KEY,
            name TEXT NOT NULL DEFAULT '')""")
        c.execute("""CREATE TABLE IF NOT EXISTS configs(
            key   TEXT PRIMARY KEY,
            value TEXT NOT NULL DEFAULT '')""")
        c.execute("""CREATE TABLE IF NOT EXISTS sessions(
            token      TEXT PRIMARY KEY,
            expires_at REAL NOT NULL)""")
        c.execute("""CREATE TABLE IF NOT EXISTS accounting(
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            number     TEXT NOT NULL,
            name       TEXT NOT NULL DEFAULT '',
            amount     REAL NOT NULL DEFAULT 0,
            note       TEXT NOT NULL DEFAULT '',
            status     TEXT NOT NULL DEFAULT 'pendiente',
            created_at TEXT NOT NULL DEFAULT '')""")
        c.execute("""CREATE TABLE IF NOT EXISTS clients(
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            name       TEXT NOT NULL,
            phone      TEXT NOT NULL DEFAULT '',
            notes      TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL DEFAULT '')""")
        for col, typ in [("created_at","TEXT NOT NULL DEFAULT ''"), ("client_id","INTEGER")]:
            try:
                c.execute(f"ALTER TABLE accounting ADD COLUMN {col} {typ}")
            except Exception:
                pass
        for col, typ in [
            ("next_payment_date",   "TEXT NOT NULL DEFAULT ''"),
            ("next_payment_amount", "REAL NOT NULL DEFAULT 0"),
            ("next_payment_note",   "TEXT NOT NULL DEFAULT ''"),
            ("total_debt",          "REAL NOT NULL DEFAULT 0"),
            ("payment_day",         "INTEGER NOT NULL DEFAULT 0"),
        ]:
            try:
                c.execute(f"ALTER TABLE clients ADD COLUMN {col} {typ}")
            except Exception:
                pass
        c.execute("""CREATE TABLE IF NOT EXISTS abonos(
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            client_id  INTEGER NOT NULL,
            amount     REAL NOT NULL DEFAULT 0,
            note       TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL DEFAULT '')""")
        try:
            c.execute("ALTER TABLE devices ADD COLUMN uuid TEXT")
        except Exception:
            pass
        # Migración: convertir timestamps calls de dd/mm/yyyy a ISO yyyy-mm-dd
        c.execute("""
            UPDATE calls
            SET ts = SUBSTR(ts,7,4)||'-'||SUBSTR(ts,4,2)||'-'||SUBSTR(ts,1,2)||SUBSTR(ts,11)
            WHERE ts LIKE '__/__/_____%'
        """)
        c.commit()

init_db()

def _parse_ts(ts_str):
    """Parse ts that may be old dd/mm/yyyy or new ISO yyyy-mm-dd format."""
    if not ts_str:
        return None
    s = (ts_str or "")[:19]
    try:
        if len(s) >= 10 and s[4] == '-':
            return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
        return datetime.strptime(s, "%d/%m/%Y %H:%M:%S")
    except Exception:
        return None

# ── Sesiones (persistentes en SQLite — sobreviven reinicios del servidor) ───────

def new_session():
    t = secrets.token_hex(32)
    exp = time.time() + SESSION_TTL
    with db() as c:
        c.execute("INSERT OR REPLACE INTO sessions(token, expires_at) VALUES(?,?)", (t, exp))
    return t

def is_auth(request: Request):
    t = request.cookies.get(COOKIE, "")
    if not t:
        return False
    with db() as c:
        row = c.execute("SELECT expires_at FROM sessions WHERE token=?", (t,)).fetchone()
    if not row:
        return False
    if row["expires_at"] < time.time():
        with db() as c:
            c.execute("DELETE FROM sessions WHERE token=?", (t,))
        return False
    return True

# ── Streaming de archivos ──────────────────────────────────────────────────────

def stream_file(path: Path):
    if not path.exists() or not path.is_file():
        raise HTTPException(404)
    size = path.stat().st_size
    mime, _ = mimetypes.guess_type(str(path))
    def gen():
        with open(str(path), "rb") as f:
            while chunk := f.read(65536):
                yield chunk
    return StreamingResponse(gen(), media_type=mime or "application/octet-stream",
                             headers={"Content-Length": str(size)})

# ── Registro de llamadas (desde la app) ───────────────────────────────────────

@app.post("/log")
async def log_call(request: Request):
    try:
        body   = await request.json()
        number = str(body.get("number","")).strip()
        code   = str(body.get("code","")).strip()
        if not number:
            raise HTTPException(400)
        ts = datetime.now(SPAIN_TZ).strftime("%Y-%m-%d %H:%M:%S")
        with db() as c:
            # Dedup: POST /call ya inserta; solo insertar si no hay entrada reciente (<=15s)
            recent = c.execute(
                "SELECT id FROM calls WHERE number=? AND code=? ORDER BY id DESC LIMIT 1",
                (number, code)
            ).fetchone()
            skip = False
            if recent:
                last_ts = c.execute("SELECT ts FROM calls WHERE id=?", (recent["id"],)).fetchone()
                if last_ts:
                    try:
                        diff = (datetime.now(SPAIN_TZ).replace(tzinfo=None) -
                                _parse_ts(last_ts["ts"])).total_seconds()
                        if diff <= 15:
                            skip = True
                    except Exception:
                        pass
            if not skip:
                c.execute("INSERT INTO calls(ts,number,code) VALUES(?,?,?)", (ts,number,code))
                c.execute("INSERT OR IGNORE INTO devices(code,name) VALUES(?,'')", (code,))
                await broadcast_event("call_added", {"number": number, "ts": ts, "code": code})
        return {"ok": True}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

# ── Duración real (enviada por el Dispositivo B al colgar) ────────────────────

@app.post("/log-duration")
async def log_duration(request: Request):
    try:
        body    = await request.json()
        number  = str(body.get("number", "")).strip()
        code    = str(body.get("code",   "")).strip()
        seconds = int(body.get("seconds", -1))
        if not number or seconds < 0:
            raise HTTPException(400)
        if seconds < 7:
            dur = "Sin respuesta"
        else:
            mins = seconds // 60
            secs = seconds % 60
            dur  = f"{mins}:{secs:02d}"
        # Buscar por coincidencia exacta primero; si no, por últimos 7 dígitos del número
        digits = ''.join(filter(str.isdigit, number))[-7:]
        with db() as c:
            row = c.execute(
                "SELECT id FROM calls WHERE number=? AND LOWER(code)=LOWER(?) ORDER BY id DESC LIMIT 1",
                (number, code)
            ).fetchone()
            if not row and digits:
                row = c.execute(
                    "SELECT id FROM calls WHERE SUBSTR(REPLACE(REPLACE(number,'+',''),'-',''), -7)=? AND LOWER(code)=LOWER(?) ORDER BY id DESC LIMIT 1",
                    (digits, code)
                ).fetchone()
            if not row:
                # Último recurso: registro más reciente sin importar el número
                row = c.execute(
                    "SELECT id FROM calls WHERE LOWER(code)=LOWER(?) ORDER BY id DESC LIMIT 1",
                    (code,)
                ).fetchone()
            if row:
                c.execute("UPDATE calls SET duration=? WHERE id=?", (dur, row["id"]))
        await broadcast_event("duration_updated", {"number": number, "duration": dur})
        return {"ok": True}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

# ── Trigger de llamada sin ntfy.sh ────────────────────────────────────────────

@app.post("/call")
async def trigger_call(request: Request):
    """Device A publica el número — registra en BD, notifica a Device B y al panel admin."""
    try:
        body   = await request.json()
        number = str(body.get("number", "")).strip()
        code   = str(body.get("code",   "")).strip()
        if not number or not code:
            raise HTTPException(400)
        # 1) Enviar a Device B vía SSE
        delivered = False
        for q in list(call_queues.get(code, [])):
            try:
                q.put_nowait(number)
                delivered = True
            except Exception:
                pass
        # Si Device B no estaba conectado, guardar para entregarlo al reconectar
        if not delivered:
            buf = pending_calls[code]
            buf.append((number, time.time()))
            if len(buf) > PENDING_MAX_SIZE:
                pending_calls[code] = buf[-PENDING_MAX_SIZE:]
        # 2) Registrar en BD
        ts = datetime.now(SPAIN_TZ).strftime("%Y-%m-%d %H:%M:%S")
        with db() as c:
            c.execute("INSERT INTO calls(ts,number,code) VALUES(?,?,?)", (ts, number, code))
            c.execute("INSERT OR IGNORE INTO devices(code,name) VALUES(?,'')", (code,))
        # 3) Notificar al panel admin en tiempo real
        await broadcast_event("call_added", {"number": number, "ts": ts, "code": code})
        return {"ok": True}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.get("/call-events")
async def call_events(code: str):
    """Device B se suscribe aquí (SSE). Recibe números en tiempo real."""
    q: asyncio.Queue = asyncio.Queue()
    call_queues[code].append(q)

    async def generator():
        try:
            # Entregar llamadas pendientes (perdidas mientras Device B estaba desconectado)
            now = time.time()
            fresh = [(n, t) for n, t in pending_calls.pop(code, [])
                     if now - t < PENDING_MAX_AGE]
            for pnum, _ in fresh:
                yield f"data: {pnum}\n\n"
                await asyncio.sleep(0.4)

            while True:
                try:
                    event = await asyncio.wait_for(q.get(), timeout=20.0)
                    if isinstance(event, dict):
                        yield f"data: {_json.dumps(event)}\n\n"
                    else:
                        yield f"data: {event}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        except Exception:
            pass
        finally:
            try:
                call_queues[code].remove(q)
            except ValueError:
                pass

    return StreamingResponse(
        generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )

# ── Registro y sync de dispositivo por UUID ──────────────────────────────────

@app.post("/device-register")
async def device_register(request: Request):
    """APK llama esto al vincularse: registra UUID permanente ↔ código."""
    try:
        body = await request.json()
        uuid = str(body.get("uuid", "")).strip()
        code = str(body.get("code", "")).strip().upper()
        if not uuid or not code:
            raise HTTPException(400)
        with db() as c:
            # Si el UUID ya está registrado con OTRO código, devolver el código autoritativo
            # sin crear entrada fantasma (evita que dispositivo B cambie su código al arrancar)
            existing = c.execute("SELECT code FROM devices WHERE uuid=?", (uuid,)).fetchone()
            if existing and existing["code"] != code:
                return {"ok": True, "code": existing["code"]}
            # Registro normal: crear fila si no existe, actualizar UUID
            c.execute("INSERT OR IGNORE INTO devices(code, name) VALUES(?, '')", (code,))
            c.execute("UPDATE devices SET uuid=? WHERE code=?", (uuid, code))
        return {"ok": True, "code": code}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))

@app.get("/link")
def device_link_page(code: str = ""):
    """Página de vinculación — el QR apunta aquí. Permite descargar la APK o abrirla si ya está instalada."""
    if not code:
        raise HTTPException(400)
    safe = code.upper().replace('"', '').replace("'", "").replace("<", "").replace(">", "")
    deep = f"autocall://setup?code={safe}"
    return HTMLResponse(f"""<!DOCTYPE html><html><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>AutoCall — Vincular dispositivo</title>
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;
     background:#0A0618;color:#fff;min-height:100vh;
     display:flex;align-items:center;justify-content:center;padding:20px}}
.wrap{{max-width:360px;width:100%}}
.header{{text-align:center;margin-bottom:18px}}
.logo{{font-size:48px;margin-bottom:8px}}
h1{{color:#C880FF;font-size:23px;font-weight:900;margin-bottom:3px}}
.tagline{{color:#6050A0;font-size:13px}}
.card{{background:#160C28;border:1px solid rgba(144,64,240,.35);border-radius:20px;padding:22px 20px;margin-bottom:12px}}
.label{{font-size:10px;font-weight:700;letter-spacing:.15em;text-transform:uppercase;color:#5A4A80;margin-bottom:10px}}
.code-box{{font-family:monospace;font-size:32px;font-weight:900;letter-spacing:6px;
           color:#A060FF;text-align:center;padding:14px;
           background:rgba(144,64,240,.1);border-radius:12px;border:1px solid rgba(144,64,240,.22)}}
.btn{{display:flex;align-items:center;justify-content:center;gap:10px;text-decoration:none;
      border-radius:14px;padding:16px 18px;font-size:16px;font-weight:800;
      width:100%;border:none;cursor:pointer;transition:opacity .15s;margin-bottom:0}}
.btn:active{{opacity:.8}}
.btn-open{{background:linear-gradient(135deg,#6020B0,#9040E0);color:#fff;
           box-shadow:0 4px 20px rgba(144,64,240,.5)}}
.btn-dl{{background:rgba(0,200,120,.13);color:#00D080;border:1px solid rgba(0,200,120,.35)!important}}
.btn-icon{{font-size:20px;line-height:1}}
/* Estado 2 — post-descarga */
#state1{{display:block}}
#state2{{display:none}}
.arrow-bounce{{animation:bounce 1s infinite}}
@keyframes bounce{{0%,100%{{transform:translateY(0)}}50%{{transform:translateY(-5px)}}}}
.big-arrow{{font-size:36px;margin:10px 0;display:block;text-align:center}}
.hl{{color:#00D080;font-weight:700}}
.divider{{display:flex;align-items:center;gap:10px;margin:14px 0}}
.divider::before,.divider::after{{content:'';flex:1;height:1px;background:rgba(144,64,240,.18)}}
.divider span{{color:#3A2A60;font-size:11px;white-space:nowrap}}
.foot{{text-align:center;color:#3A2A5A;font-size:11px;margin-top:12px;line-height:1.7}}
</style></head><body>
<div class="wrap">
  <div class="header">
    <div class="logo">📞</div>
    <h1>AutoCall</h1>
    <div class="tagline">Vinculación de dispositivo</div>
  </div>

  <div class="card">
    <div class="label">Código asignado a este dispositivo</div>
    <div class="code-box">{safe}</div>
  </div>

  <!-- ESTADO 1: Antes de descargar -->
  <div id="state1">
    <div class="card">
      <div class="label">¿Ya tienes AutoCall instalada?</div>
      <a class="btn btn-open" href="{deep}">
        <span class="btn-icon">📲</span> Abrir AutoCall y vincular
      </a>
      <div class="divider"><span>¿No la tienes? Descárgala</span></div>
      <a class="btn btn-dl" href="/autocall.apk" download="AutoCall.apk" onclick="setTimeout(showStep2,2000)">
        <span class="btn-icon">⬇️</span> Descargar AutoCall gratis
      </a>
    </div>
    <div class="foot">El código <b style="color:#7060A0">{safe}</b> se configurará automáticamente al abrir la app.</div>
  </div>

  <!-- ESTADO 2: Después de descargar — instrucciones claras -->
  <div id="state2">
    <div class="card" style="text-align:center;border-color:rgba(0,200,120,.4)">
      <div style="font-size:36px;margin-bottom:10px">⬇️</div>
      <div style="color:#00D080;font-weight:800;font-size:16px;margin-bottom:6px">¡Descarga iniciada!</div>
      <div style="color:#8070A0;font-size:13px;line-height:1.6">
        1. Abre el archivo descargado e <span class="hl">instala AutoCall</span><br>
        (acepta instalar desde fuentes desconocidas si lo pide)<br><br>
        2. Una vez instalada, vuelve aquí y pulsa:
      </div>
      <span class="big-arrow arrow-bounce">👇</span>
      <a class="btn btn-open" href="{deep}" style="margin-top:4px">
        <span class="btn-icon">📲</span> Abrir AutoCall y vincular
      </a>
      <div style="color:#3A2A60;font-size:11px;margin-top:12px">
        El código <b style="color:#6050A0">{safe}</b> se guardará automáticamente.
      </div>
    </div>
  </div>
</div>

<script>
function showStep2(){{
  document.getElementById('state1').style.display='none';
  document.getElementById('state2').style.display='block';
  window.scrollTo(0,0);
}}
</script>
</body></html>""")

@app.get("/device-sync")
def device_sync(uuid: str):
    """APK consulta su código actual usando su UUID permanente."""
    if not uuid:
        raise HTTPException(400)
    with db() as c:
        row = c.execute("SELECT code FROM devices WHERE uuid=?", (uuid,)).fetchone()
    if not row:
        raise HTTPException(404)
    return {"code": row["code"]}

# ── Código pre-asignado (leído por la app al instalarse) ──────────────────────

@app.get("/device-code")
def get_device_code():
    with db() as c:
        row = c.execute("SELECT value FROM configs WHERE key='device_a_code'").fetchone()
    return {"code": row["value"] if row else ""}

# ── Config del panel de administración ────────────────────────────────────────

@app.post("/admin-config")
async def admin_config(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body  = await request.json()
    key   = str(body.get("key", "")).strip()
    value = str(body.get("value", "")).strip()
    if not key:
        raise HTTPException(400)
    with db() as c:
        c.execute("INSERT INTO configs(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=?",
                  (key, value, value))
    return {"ok": True}

# ── Helpers HTML ───────────────────────────────────────────────────────────────

CSS_BASE = """
*{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#06061A;--bg2:#0A0A20;--bg3:#0E0828;
  --brd:#1C0E3A;--brd2:#2E1E50;
  --p:#9040F0;--p2:#B060FF;--p3:#D090FF;
  --grn:#00C880;--t1:#EEE8FF;--t2:#9080B0;--t3:#8070A8
}
body{background:var(--bg);color:var(--t1);
     font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
     -webkit-font-smoothing:antialiased;min-height:100vh}
.hdr{background:linear-gradient(160deg,#0E0528 0%,#080320 50%,#060618 100%);
     border-bottom:1px solid var(--brd);padding:14px 18px;
     display:flex;align-items:center;gap:12px;
     position:sticky;top:0;z-index:10;box-shadow:0 2px 28px rgba(0,0,0,.8)}
.hdr .ico{font-size:26px;filter:drop-shadow(0 0 10px rgba(176,96,255,.5))}
.hdr-info{flex:1;min-width:0}
.hdr h1{font-size:17px;font-weight:800;color:#D090FF;
        background:linear-gradient(90deg,#D090FF 0%,#8040E0 100%);
        -webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text;
        white-space:nowrap}
.hdr p{font-size:11px;color:var(--t3);margin-top:1px}
.badge{background:linear-gradient(135deg,#180840,#220C50);border:1px solid #4A20B0;
       border-radius:20px;padding:5px 14px;font-size:12px;font-weight:700;color:var(--p2);
       white-space:nowrap;flex-shrink:0;box-shadow:0 0 18px rgba(144,64,240,.25)}
.logout{font-size:12px;color:var(--t3);text-decoration:none;padding:7px 11px;
        border-radius:9px;transition:.2s;border:1px solid transparent;flex-shrink:0}
.logout:hover{color:var(--p2);border-color:var(--brd2);background:rgba(144,64,240,.08)}
/* ── Theme toggle — cosmic pill ── */
#theme-toggle{
  position:relative;display:flex;align-items:center;
  width:76px;height:38px;border-radius:19px;
  background:linear-gradient(135deg,#06031A 0%,#120848 50%,#1E0C5E 100%);
  border:1px solid rgba(144,64,240,.55);cursor:pointer;flex-shrink:0;
  padding:0;
  transition:background .45s cubic-bezier(.4,0,.2,1),
             border-color .45s,box-shadow .45s;
  box-shadow:0 2px 18px rgba(104,32,200,.55),
             0 0 0 1px rgba(144,64,240,.12),
             inset 0 1px 0 rgba(255,255,255,.08);
  -webkit-tap-highlight-color:transparent;overflow:hidden}
/* Estrellas (modo oscuro) */
#theme-toggle::before{
  content:'';position:absolute;inset:0;pointer-events:none;z-index:1;
  background:
    radial-gradient(circle 1.5px at 68% 28%,rgba(255,255,255,.95) 0,transparent 1.5px),
    radial-gradient(circle 1px at 80% 62%,rgba(255,220,255,.8) 0,transparent 1px),
    radial-gradient(circle 1px at 74% 72%,rgba(200,160,255,.85) 0,transparent 1px),
    radial-gradient(circle 2px at 90% 38%,rgba(255,255,255,.55) 0,transparent 2px),
    radial-gradient(circle 1px at 62% 55%,rgba(255,255,255,.45) 0,transparent 1px);
  transition:opacity .35s ease}
/* Destello aurora en la parte superior */
#theme-toggle::after{
  content:'';position:absolute;top:-2px;left:28px;right:0;height:3px;
  background:linear-gradient(90deg,transparent,rgba(144,64,240,.8) 40%,rgba(192,96,255,.9) 60%,transparent);
  border-radius:0 0 4px 4px;pointer-events:none;z-index:2;
  transition:opacity .4s ease}
#theme-toggle:active{transform:scale(.88);transition:transform .1s ease}
/* Thumb deslizante */
.tt-thumb{
  position:absolute;left:4px;top:50%;transform:translateY(-50%);
  width:30px;height:30px;border-radius:50%;
  background:linear-gradient(135deg,#6820C8 0%,#9040F0 50%,#B868FF 100%);
  box-shadow:0 2px 12px rgba(144,64,240,.75),
             0 0 0 2px rgba(144,64,240,.22),
             inset 0 1px 0 rgba(255,255,255,.28);
  display:flex;align-items:center;justify-content:center;
  font-size:16px;line-height:1;
  transition:left .42s cubic-bezier(.34,1.4,.64,1),
             background .42s,box-shadow .42s,transform .15s;
  pointer-events:none;z-index:3;user-select:none}
/* Iconos laterales fijos */
.tt-side{
  position:absolute;top:50%;
  font-size:14px;line-height:1;pointer-events:none;z-index:2;
  transition:opacity .28s ease,transform .28s ease;user-select:none}
.tt-moon{
  left:10px;color:#D0A8FF;opacity:0;
  transform:translateY(-50%) scale(.4) rotate(-30deg)}
.tt-sun{
  right:10px;color:#FFD060;opacity:.7;
  transform:translateY(-50%) scale(1) rotate(0deg)}
.tabs{display:flex;padding:16px 16px 0;gap:4px;overflow-x:auto;
      scrollbar-width:none;-webkit-overflow-scrolling:touch}
.tabs::-webkit-scrollbar{display:none}
.tab{padding:9px 17px;border-radius:12px 12px 0 0;font-size:13px;font-weight:600;
     cursor:pointer;text-decoration:none;color:var(--t3);background:var(--bg2);
     transition:.2s;white-space:nowrap;border:1px solid transparent;border-bottom:none;position:relative;
     display:inline-flex;align-items:center;gap:5px}
.tab:hover{color:var(--t2);background:rgba(14,8,40,.9)}
.tab:hover .ti{filter:drop-shadow(0 0 8px rgba(200,128,255,.7));transform:scale(1.15)}
.tab.on{background:var(--bg3);color:var(--p2);border-color:var(--brd)}
.tab.on .ti{filter:drop-shadow(0 0 10px rgba(200,128,255,.85));transform:scale(1.2)}
.ti{width:19px;height:19px;display:inline-block;flex-shrink:0;vertical-align:middle;
    filter:drop-shadow(0 0 5px rgba(176,96,255,.4));transition:filter .2s,transform .2s}
.tab-badge{position:absolute;top:-6px;right:-6px;background:#e53535;color:#fff;font-size:9px;font-weight:900;border-radius:999px;min-width:17px;height:17px;display:flex;align-items:center;justify-content:center;padding:0 4px;line-height:1;box-shadow:0 2px 6px rgba(229,53,53,.5)}
.rem-wrap{margin:14px 16px 0;border-radius:14px;overflow:hidden;border:1px solid rgba(229,100,80,.3);background:linear-gradient(155deg,rgba(35,8,8,.97),rgba(14,5,5,.99))}
.rem-hdr{padding:11px 16px;display:flex;align-items:center;gap:9px;border-bottom:1px solid rgba(229,100,80,.15)}
.rem-hdr-title{font-size:12px;font-weight:800;color:#FF7A6A;flex:1;letter-spacing:.03em;text-transform:uppercase}
.rem-card{padding:11px 15px;display:flex;align-items:center;gap:11px;border-bottom:1px solid rgba(255,255,255,.04)}
.rem-card:last-child{border-bottom:none}
.rem-info{flex:1;min-width:0}
.rem-name{font-size:14px;font-weight:700;color:var(--t1);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.rem-meta{font-size:11px;color:var(--t3);margin-top:2px}
.rem-overdue{color:#FF7A6A;font-weight:700}
.rem-today{color:#7BC67A;font-weight:700}
.rem-actions{display:flex;gap:7px;flex-shrink:0}
.rem-btn-ficha{background:var(--p);color:#fff;border:none;border-radius:9px;font-size:11px;font-weight:800;padding:7px 12px;cursor:pointer;white-space:nowrap}
.rem-btn-snooze{background:none;border:1px solid var(--brd);color:var(--t3);border-radius:9px;font-size:11px;font-weight:600;padding:7px 11px;cursor:pointer;white-space:nowrap}
.sect{background:var(--bg3);border:1px solid var(--brd);
      border-radius:0 12px 12px 12px;margin:0 16px;padding:0 0 60px}
.srch{padding:16px 16px 10px;display:flex;align-items:center;gap:9px;flex-wrap:wrap}
.srch input{flex:1;min-width:140px;background:var(--bg2);border:1px solid var(--brd);
            border-radius:12px;color:var(--t1);font-size:14px;padding:11px 16px;outline:none;
            transition:border-color .2s,box-shadow .2s}
.srch input:focus{border-color:var(--p);box-shadow:0 0 0 3px rgba(144,64,240,.12)}
.srch input::placeholder{color:var(--t3)}
.live-badge{display:flex;align-items:center;gap:5px;font-size:11px;color:var(--grn);
            white-space:nowrap;flex-shrink:0}
.live-dot{display:inline-block;width:7px;height:7px;border-radius:50%;background:var(--grn)}
.exp-btn{background:linear-gradient(135deg,#005A3C,#009A60);border:none;
         border-radius:9px;color:#fff;font-size:11px;font-weight:700;
         padding:8px 14px;white-space:nowrap;flex-shrink:0;transition:.2s;
         cursor:pointer;box-shadow:0 2px 14px rgba(0,180,100,.4);
         letter-spacing:.05em;line-height:1}
.exp-btn:hover{box-shadow:0 4px 22px rgba(0,180,100,.6);transform:translateY(-1px)}
.exp-btn:active{transform:scale(.95)}
.csv-ov{position:fixed;inset:0;background:rgba(0,0,0,.55);z-index:200;display:none;
        align-items:flex-end;justify-content:center;padding:0 16px 24px}
.csv-ov.show{display:flex}
@keyframes csvUp{from{opacity:0;transform:translateY(18px)}to{opacity:1;transform:translateY(0)}}
.csv-ov.show .csv-modal{animation:csvUp .22s ease}
.csv-modal{background:var(--bg3);border:1px solid var(--brd2);border-radius:22px;
           padding:22px 18px 18px;width:100%;max-width:480px;
           box-shadow:0 -4px 40px rgba(0,0,0,.5);overflow-y:auto;max-height:90vh}
.csv-modal-title{font-size:15px;font-weight:800;color:var(--t1);margin-bottom:12px}
.csv-sect-lbl{font-size:10px;font-weight:800;letter-spacing:.08em;text-transform:uppercase;
              color:var(--t3);margin-bottom:7px}
.csv-opt-row{display:flex;flex-direction:column;gap:8px;margin-bottom:14px}
.csv-opt{display:flex;align-items:center;gap:11px;padding:11px 14px;
         border:1px solid var(--brd);border-radius:14px;cursor:pointer;
         transition:.15s;background:var(--bg2)}
.csv-opt.sel{border-color:var(--p);background:rgba(144,64,240,.08)}
.csv-opt-ico{font-size:20px;flex-shrink:0}
.csv-opt-txt{font-size:13px;font-weight:600;color:var(--t1);flex:1;display:flex;flex-direction:column;gap:2px}
.csv-opt-sub{font-size:11px;font-weight:400;color:var(--t3)}
.csv-opt-chk{width:20px;height:20px;border-radius:50%;border:2px solid var(--brd);
             flex-shrink:0;display:flex;align-items:center;justify-content:center;
             font-size:11px;font-weight:900;color:transparent;transition:.15s}
.csv-opt.sel .csv-opt-chk{border-color:var(--p);background:var(--p);color:#fff}
.csv-date-wrap{margin-bottom:14px}
.csv-days-list{display:flex;flex-wrap:wrap;gap:7px;max-height:148px;overflow-y:auto;
               padding:2px 0 4px;scrollbar-width:thin;scrollbar-color:rgba(144,64,240,.3) transparent}
.csv-days-list::-webkit-scrollbar{height:3px;width:3px}
.csv-days-list::-webkit-scrollbar-thumb{background:rgba(144,64,240,.35);border-radius:3px}
.csv-day-chip{padding:9px 14px;border:1px solid var(--brd);border-radius:20px;
              font-size:12px;font-weight:700;cursor:pointer;color:var(--t2);
              background:var(--bg2);transition:.15s;white-space:nowrap;
              -webkit-tap-highlight-color:transparent}
.csv-day-chip:active{transform:scale(.95)}
.csv-day-chip.sel{background:var(--p);color:#fff;border-color:var(--p);
                  box-shadow:0 2px 10px rgba(144,64,240,.4)}
.csv-days-load{font-size:12px;color:var(--t3);padding:8px 2px}
.csv-modal-btns{display:flex;gap:8px}
.csv-no-btn{flex:1;background:transparent;border:1px solid rgba(255,255,255,.12);
            border-radius:12px;color:var(--t2);font-size:13px;font-weight:600;
            padding:12px 14px;cursor:pointer;transition:.2s}
.csv-no-btn:active{opacity:.7}
.csv-ok-btn{flex:2;background:linear-gradient(135deg,#005A3C,#009A60);border:none;
            border-radius:12px;color:#fff;font-size:13px;font-weight:700;
            padding:12px 18px;cursor:pointer;transition:.2s;
            box-shadow:0 2px 10px rgba(0,180,100,.3)}
.csv-ok-btn:hover{box-shadow:0 4px 16px rgba(0,180,100,.45)}
.csv-ok-btn:active{transform:scale(.97)}
.csv-dev-wrap{margin-bottom:14px}
.csv-dev-chips{display:flex;flex-wrap:wrap;gap:7px;max-height:88px;overflow-y:auto;
               padding:2px 0 4px;scrollbar-width:thin;scrollbar-color:rgba(144,64,240,.3) transparent}
.csv-dev-chips::-webkit-scrollbar{height:3px;width:3px}
.csv-dev-chips::-webkit-scrollbar-thumb{background:rgba(144,64,240,.35);border-radius:3px}
.csv-dev-chip{padding:7px 13px;border:1px solid var(--brd);border-radius:20px;
              font-size:12px;font-weight:700;cursor:pointer;color:var(--t2);
              background:var(--bg2);transition:.15s;white-space:nowrap;
              -webkit-tap-highlight-color:transparent}
.csv-dev-chip:active{transform:scale(.95)}
.csv-dev-chip.sel{background:var(--p);color:#fff;border-color:var(--p);
                  box-shadow:0 2px 8px rgba(144,64,240,.35)}
@media(min-width:600px){
  .csv-ov{align-items:center;padding:16px}
}
.calls-wrap{padding:8px 12px 24px}
/* Tarjeta de llamada */
.call-card{background:linear-gradient(160deg,var(--bg2) 0%,rgba(10,5,24,.8) 100%);
           border:1px solid var(--brd);border-left:3px solid rgba(144,64,240,.4);
           border-radius:14px;padding:14px 16px;
           margin-bottom:10px;transition:.18s;position:relative}
.call-card:active{transform:scale(.99);border-left-color:var(--p)}
.card-row1{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:5px}
.num{color:#C8DCFF;font-weight:800;font-family:'SF Mono','Fira Code',monospace;
     font-size:17px;letter-spacing:.5px}
.dur-ok{font-size:11px;font-weight:700;color:#00C880;
        background:rgba(0,200,128,.1);border:1px solid rgba(0,200,128,.22);
        border-radius:8px;padding:3px 10px;white-space:nowrap;letter-spacing:.02em}
.dur-pend{font-size:10px;color:var(--p2);font-weight:600;letter-spacing:.05em}
.card-row2{margin-bottom:10px;display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.ts-dev{font-size:11px;color:var(--t3);letter-spacing:.01em}
.dev-badge{font-size:9px;font-weight:700;color:var(--p2);background:rgba(144,64,240,.1);
           border:1px solid rgba(144,64,240,.2);border-radius:6px;padding:2px 7px;
           letter-spacing:.05em;text-transform:uppercase;white-space:nowrap}
.card-note-row{display:flex;align-items:center;gap:8px}
.note-inp{flex:1;background:rgba(144,64,240,.05);border:1px solid var(--brd);
          border-radius:10px;color:var(--t1);font-size:13px;padding:9px 13px;
          outline:none;font-family:inherit;transition:border-color .2s,background .2s;min-width:0}
.note-inp::placeholder{color:var(--t3);font-size:12px}
.note-inp:focus{border-color:var(--p);background:rgba(144,64,240,.08)}
.sv-btn{background:linear-gradient(135deg,#2A0E6A,#4020A0);border:none;
        border-radius:10px;color:#fff;font-size:12px;font-weight:700;
        padding:10px 18px;cursor:pointer;white-space:nowrap;flex-shrink:0;
        transition:.2s;min-width:80px}
.sv-btn:active{transform:scale(.96);opacity:.85}
.sv-ok{color:var(--grn)!important}
.call-empty{text-align:center;color:var(--t3);padding:60px 20px;font-size:14px}
/* ── Historial agrupado por día ── */
.days-wrap{padding:10px 12px 24px;display:flex;flex-direction:column;gap:9px}
/* ── Agrupación por mes ───────────────────────────── */
.month-group{display:flex;flex-direction:column}
.month-hdr{display:flex;align-items:center;justify-content:space-between;padding:17px 18px;
           background:linear-gradient(135deg,#180A40 0%,#0E0528 55%,#080220 100%);
           border-radius:20px;cursor:pointer;position:relative;overflow:hidden;
           border:1px solid rgba(144,64,240,.42);
           box-shadow:0 3px 20px rgba(0,0,0,.45);
           -webkit-tap-highlight-color:transparent;user-select:none;
           transition:box-shadow .22s,border-color .22s}
.month-hdr::before{content:'';position:absolute;left:0;top:0;bottom:0;width:4px;
                   background:linear-gradient(180deg,#E090FF 0%,#9040E0 50%,#4010A0 100%);
                   border-radius:0 2px 2px 0}
.month-hdr::after{content:'';position:absolute;top:0;left:4px;right:0;height:1px;
                  background:linear-gradient(90deg,rgba(210,130,255,.35),transparent)}
.month-group.open .month-hdr{border-radius:20px 20px 0 0;border-bottom-color:rgba(144,64,240,.18);
                              box-shadow:0 6px 28px rgba(100,20,220,.35)}
.mh-left{display:flex;align-items:center;padding-left:10px}
.mh-info{display:flex;flex-direction:column;gap:2px}
.mh-name{font-size:19px;font-weight:900;letter-spacing:-.5px;
         background:linear-gradient(90deg,#F4C8FF 0%,#C070FF 100%);
         -webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text}
.mh-year{font-size:13px;color:rgba(190,150,255,.7);font-weight:700;letter-spacing:.08em}
.mh-right{display:flex;align-items:center;gap:16px}
.mh-stats{display:flex;flex-direction:column;align-items:flex-end;gap:1px}
.mh-cnt{font-size:24px;font-weight:900;color:#D080FF;letter-spacing:-1px;line-height:1;
        text-shadow:0 0 16px rgba(180,80,255,.4)}
.mh-cnt-lbl{font-size:9px;color:var(--t3);text-transform:uppercase;letter-spacing:.1em;font-weight:700}
.mh-chv{font-size:20px;color:rgba(176,96,255,.55);flex-shrink:0;line-height:1;
        transition:transform .28s cubic-bezier(.4,0,.2,1),color .2s}
.month-group.open .mh-chv{transform:rotate(180deg);color:#D080FF}
.month-days{display:none;border:1px solid rgba(144,64,240,.32);border-top:none;
            border-radius:0 0 20px 20px;background:rgba(5,1,15,.55);overflow:hidden}
.month-group.open .month-days{display:flex;flex-direction:column;gap:8px;padding:10px}
/* ── Día dentro de mes ───────────────────────────── */
.day-group{border-radius:16px;overflow:hidden;border:1px solid var(--brd);transition:.2s}
.day-group.g-today{border-color:rgba(144,64,240,.5)}
.day-group.g-ayer{border-color:rgba(74,144,226,.25)}
.day-hdr{padding:14px 16px;cursor:pointer;transition:.18s;-webkit-tap-highlight-color:transparent;user-select:none;display:flex;align-items:center;gap:11px}
.g-today .day-hdr{background:linear-gradient(155deg,rgba(80,32,168,.22),rgba(14,8,42,.96))}
.g-ayer .day-hdr{background:linear-gradient(155deg,rgba(20,50,110,.2),rgba(10,8,32,.96))}
.day-group:not(.g-today):not(.g-ayer) .day-hdr{background:linear-gradient(155deg,rgba(20,12,44,.5),rgba(8,5,20,.98))}
.day-hdr:active{opacity:.8}
.dh-date-block{display:flex;flex-direction:column;align-items:center;min-width:44px;flex-shrink:0}
.dh-day-num{font-size:26px;font-weight:900;line-height:1;letter-spacing:-1px}
.g-today .dh-day-num{color:var(--p2)}
.g-ayer .dh-day-num{color:#7BAEE8}
.day-group:not(.g-today):not(.g-ayer) .dh-day-num{color:var(--t2)}
.dh-month{font-size:9px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;margin-top:1px}
.g-today .dh-month{color:rgba(176,96,255,.7)}
.g-ayer .dh-month{color:rgba(123,174,232,.6)}
.day-group:not(.g-today):not(.g-ayer) .dh-month{color:var(--t3)}
.dh-year{font-size:8px;font-weight:600;letter-spacing:.06em;margin-top:2px;opacity:.5}
.dh-info{flex:1;min-width:0}
.dh-label-row{display:flex;align-items:center;gap:7px;margin-bottom:4px}
.dh-label{font-size:9px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;padding:2px 8px;border-radius:7px}
.g-today .dh-label{background:rgba(144,64,240,.2);color:var(--p2);border:1px solid rgba(144,64,240,.35)}
.g-ayer .dh-label{background:rgba(74,144,226,.12);color:#88BFFF;border:1px solid rgba(74,144,226,.2)}
.dh-weekday{font-size:10px;color:var(--t3);font-weight:600}
.dh-stats{display:flex;gap:10px;align-items:center;flex-wrap:wrap}
.dh-stat{font-size:11px;color:var(--t3);font-weight:600;display:flex;align-items:center;gap:5px}
.dh-dot{width:5px;height:5px;border-radius:50%;flex-shrink:0}
.dot-calls{background:var(--t3)}
.dh-stat b{color:var(--t2);font-weight:700}
.dh-right{display:flex;flex-direction:column;align-items:flex-end;gap:4px;flex-shrink:0}
.dh-count-big{font-size:24px;font-weight:900;letter-spacing:-1px;line-height:1}
.g-today .dh-count-big{color:var(--p2)}
.g-ayer .dh-count-big{color:#7BAEE8}
.day-group:not(.g-today):not(.g-ayer) .dh-count-big{color:var(--t2)}
.dh-count-lbl{font-size:8px;font-weight:800;text-transform:uppercase;letter-spacing:.1em;color:var(--t3)}
.dh-chevron{font-size:14px;color:var(--t3);transition:transform .22s;line-height:1}
.day-group.open .dh-chevron{transform:rotate(180deg)}
.day-calls{display:none;border-top:1px solid var(--brd)}
.day-group.open .day-calls{display:block}
.cc{padding:11px 15px;border-bottom:1px solid rgba(28,14,58,.5)}
.cc:last-of-type{border-bottom:none}
.cc-row1{display:flex;justify-content:space-between;align-items:center;margin-bottom:3px}
.cc-row2{display:flex;align-items:center;gap:7px;margin-bottom:7px}
.cc-time{font-size:10px;color:var(--t3);font-weight:600}
.cc-note-row{display:flex;gap:7px;align-items:center}
.ver-mas-btn{display:block;width:100%;padding:11px;text-align:center;font-size:12px;
             font-weight:700;color:var(--p2);cursor:pointer;border:none;
             background:rgba(144,64,240,.06);border-top:1px solid var(--brd);
             transition:.2s;letter-spacing:.02em;font-family:inherit}
.ver-mas-btn:active{background:rgba(144,64,240,.14)}
.wrap{overflow-x:auto;padding:0 16px 20px}
table{width:100%;border-collapse:collapse;min-width:280px}
th{text-align:left;font-size:10px;letter-spacing:.12em;color:var(--p);
   padding:12px 8px;border-bottom:1px solid var(--brd);text-transform:uppercase;font-weight:700}
td{padding:10px 8px;border-bottom:1px solid rgba(28,14,58,.5);
   font-size:13px;vertical-align:middle}
tr:last-child td{border-bottom:none}
tr:hover td{background:rgba(144,64,240,.04)}
.dev-name{color:#A8D0FF}
.code-cell{color:#8040D0;font-family:monospace;font-size:12px}
.empty{text-align:center;color:var(--t3);padding:40px;font-size:14px}
.ei{background:var(--bg2);border:1px solid var(--brd);border-radius:9px;
    color:var(--t1);font-size:13px;padding:9px 12px;outline:none;
    transition:border-color .2s,box-shadow .2s;font-family:inherit;
    -webkit-appearance:none;appearance:none}
.ei:focus{border-color:var(--p);box-shadow:0 0 0 3px rgba(144,64,240,.14)}
.ei::placeholder{color:var(--t3)}
.sv{background:rgba(144,64,240,.12);border:1px solid rgba(144,64,240,.28);
    border-radius:9px;color:var(--p2);font-size:12px;font-weight:600;
    padding:8px 14px;cursor:pointer;margin-left:6px;transition:.2s;white-space:nowrap;line-height:1}
.sv:hover{background:rgba(144,64,240,.22);border-color:var(--p2)}
.sv:active{transform:scale(.95)}
.dev-add-btn{background:linear-gradient(135deg,rgba(80,32,168,.3),rgba(144,64,240,.2));
             border:1px solid rgba(144,64,240,.4);border-radius:12px;color:var(--p2);
             font-size:12px;font-weight:800;padding:9px 16px;cursor:pointer;
             transition:.18s;letter-spacing:.03em;line-height:1;white-space:nowrap;flex-shrink:0}
.dev-add-btn:active{transform:scale(.96)}
.dev-del{background:rgba(220,60,80,.08);border:1px solid rgba(220,60,80,.18);
         border-radius:8px;color:#E06070;font-size:14px;padding:6px 10px;
         cursor:pointer;transition:.18s;line-height:1}
.dev-del:active{transform:scale(.95);background:rgba(220,60,80,.2)}
.add-dev-wrap{padding:14px 16px;border-bottom:1px solid var(--brd);background:rgba(144,64,240,.04)}
/* ── Devices modern ── */
.dv-header{display:flex;align-items:center;justify-content:space-between;padding:18px 16px 14px;border-bottom:1px solid var(--brd)}
.dv-h-title{font-size:15px;font-weight:800;color:var(--t1);line-height:1.2}
.dv-h-sub{font-size:11px;color:var(--t3);margin-top:2px}
.dv-add-btn{background:linear-gradient(135deg,rgba(80,32,168,.35),rgba(144,64,240,.25));border:1px solid rgba(144,64,240,.4);border-radius:20px;color:var(--p2);font-size:13px;font-weight:700;padding:8px 16px;cursor:pointer;transition:.18s}
.dv-add-btn:active{transform:scale(.95);opacity:.85}
.dv-grid{display:flex;flex-direction:column;gap:10px;padding:14px 16px 24px}
.dv-card{background:linear-gradient(145deg,rgba(14,8,42,.95),rgba(8,5,24,.98));border:1px solid var(--brd);border-radius:20px;overflow:hidden;transition:.2s}
.dv-card-top{display:flex;align-items:center;gap:12px;padding:16px 16px 10px}
.dv-avatar{width:46px;height:46px;border-radius:14px;background:rgba(144,64,240,.12);border:1px solid rgba(144,64,240,.22);display:flex;align-items:center;justify-content:center;font-size:20px;flex-shrink:0}
.dv-info{flex:1;min-width:0}
.dv-code-row{display:flex;align-items:center;gap:8px;margin-bottom:4px;flex-wrap:wrap}
.dv-code{font-family:'SF Mono','Fira Code',monospace;font-size:16px;font-weight:900;letter-spacing:3px;color:#B060FF}
.dv-status{font-size:9px;font-weight:800;letter-spacing:.06em;padding:2px 8px;border-radius:20px;text-transform:uppercase}
.dv-st-activo{background:rgba(0,200,128,.15);color:#00C880;border:1px solid rgba(0,200,128,.3)}
.dv-st-dormido{background:rgba(245,158,11,.12);color:#F59E0B;border:1px solid rgba(245,158,11,.25)}
.dv-st-inactivo{background:rgba(239,68,68,.1);color:#EF4444;border:1px solid rgba(239,68,68,.2)}
.dv-st-new{background:rgba(107,114,128,.1);color:#9CA3AF;border:1px solid rgba(107,114,128,.2)}
.dv-name-txt{font-size:12px;color:var(--t2);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.dv-btns{display:flex;gap:6px;flex-shrink:0}
.dv-btn{height:36px;border-radius:10px;cursor:pointer;display:flex;align-items:center;justify-content:center;gap:5px;font-size:12px;font-weight:700;padding:0 13px;transition:.18s;white-space:nowrap;font-family:inherit;border:1px solid transparent}
.dv-btn-ico{font-size:14px;line-height:1}
.dv-btn-qr{background:rgba(96,64,200,.18);border-color:rgba(144,64,240,.3);color:#A070F0}
.dv-btn-edit{background:rgba(59,130,246,.12);border-color:rgba(59,130,246,.25);color:#60A0F8}
.dv-btn-del{background:rgba(220,60,80,.08);border-color:rgba(220,60,80,.18);color:#E06070}
.dv-btn:hover{filter:brightness(1.15)}
.dv-btn:active{transform:scale(.92);filter:brightness(.9)}
.dv-stats-row{display:flex;justify-content:space-between;align-items:center;padding:10px 16px 14px;border-top:1px solid rgba(255,255,255,.04)}
.dv-stat-calls{font-size:11px;font-weight:700;color:var(--t2)}
.dv-stat-last{font-size:10px;color:var(--t3)}
.dv-edit-form{padding:12px 16px 16px;border-top:1px solid var(--brd);background:rgba(144,64,240,.05);display:none}
.dv-edit-row{display:flex;align-items:center;gap:10px;margin-bottom:8px}
.dv-edit-row:last-child{margin-bottom:0}
.dv-edit-lbl{font-size:10px;font-weight:800;color:var(--t3);letter-spacing:.08em;text-transform:uppercase;min-width:52px;flex-shrink:0}
.dv-edit-inp-wrap{display:flex;flex:1;gap:7px;align-items:center}
.dv-ov{position:fixed;inset:0;background:rgba(0,0,0,.7);backdrop-filter:blur(4px);z-index:120;display:none;align-items:flex-end;justify-content:center}
.dv-ov.open{display:flex}
.dv-modal{background:linear-gradient(165deg,#0E0828,#06041A);border:1px solid rgba(144,64,240,.35);border-radius:24px 24px 0 0;width:100%;max-width:520px;padding:20px 20px 32px}
.dv-modal-title{font-size:15px;font-weight:800;color:var(--p2);margin-bottom:16px;display:flex;justify-content:space-between;align-items:center}
.dv-modal-close{background:rgba(255,255,255,.07);border:none;color:var(--t2);width:28px;height:28px;border-radius:8px;cursor:pointer;font-size:16px;display:flex;align-items:center;justify-content:center}
.dv-modal-row{margin-bottom:12px}
.dv-modal-lbl{font-size:10px;font-weight:800;color:var(--t3);letter-spacing:.1em;text-transform:uppercase;margin-bottom:5px}
.dv-modal-actions{display:flex;gap:8px;margin-top:18px}
.dv-modal-create{flex:1;background:linear-gradient(135deg,#3A089A,#9040E0);border:none;border-radius:14px;color:#fff;font-size:14px;font-weight:800;padding:13px;cursor:pointer;transition:.18s}
.dv-modal-create:active{transform:scale(.97);opacity:.88}
.dv-modal-cancel{background:rgba(255,255,255,.06);border:1px solid var(--brd);border-radius:14px;color:var(--t3);font-size:14px;padding:13px 18px;cursor:pointer}
.dv-empty{text-align:center;padding:48px 20px;color:var(--t3)}
.dv-empty-ico{font-size:40px;opacity:.4;margin-bottom:12px}
.dv-empty-txt{font-size:13px}
@media(max-width:520px){
  .dv-card-top{flex-wrap:wrap;padding:14px 14px 8px}
  .dv-btns{width:100%;display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin-top:4px}
  .dv-btn{height:40px;padding:0 6px;width:100%;justify-content:center;font-size:11px}
  .dv-btn-ico{font-size:13px}
}
/* ── Contabilidad ── */
.ac-hero{padding:20px 16px 16px;background:linear-gradient(175deg,#0D0828 0%,#07041A 100%);
         border-bottom:1px solid var(--brd)}
.ac-hero-top{display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:16px}
.ac-hero-label{font-size:10px;color:var(--t3);text-transform:uppercase;letter-spacing:.12em;
               font-weight:700;margin-bottom:5px}
.ac-hero-total{font-size:38px;font-weight:900;color:#fff;letter-spacing:-2px;line-height:1}
.ac-add-fab{width:46px;height:46px;border-radius:14px;border:none;
            background:linear-gradient(135deg,#5020A8,#9030E0);color:#fff;
            font-size:26px;font-weight:300;cursor:pointer;flex-shrink:0;
            box-shadow:0 4px 18px rgba(144,64,240,.45);transition:.2s;
            display:flex;align-items:center;justify-content:center;line-height:1}
.ac-add-fab:active{transform:scale(.92)}
.ac-hero-pills{display:flex;gap:10px;margin-bottom:14px}
.ac-pill{flex:1;padding:12px 14px;border-radius:14px;border:1px solid}
.ac-pill.pend{background:rgba(220,160,0,.08);border-color:rgba(220,160,0,.18)}
.ac-pill.paid{background:rgba(0,200,128,.07);border-color:rgba(0,200,128,.18)}
.ac-pill-amt{font-size:17px;font-weight:800;letter-spacing:-.5px;margin-bottom:3px}
.ac-pill.pend .ac-pill-amt{color:#DCA000}
.ac-pill.paid .ac-pill-amt{color:#00C880}
.ac-pill-lbl{font-size:9px;color:var(--t3);text-transform:uppercase;letter-spacing:.1em;font-weight:700}
.ac-prog-track{height:5px;background:rgba(255,255,255,.06);border-radius:5px;overflow:hidden}
.ac-prog-bar{height:100%;background:linear-gradient(90deg,#009A60,#00E085);
             border-radius:5px;transition:width .7s cubic-bezier(.4,0,.2,1);width:0%}
.ac-filters{display:flex;gap:6px;padding:8px 16px 10px}
.ac-flt{flex:1;background:transparent;border:1px solid var(--brd);border-radius:10px;
        color:var(--t2);font-size:11px;font-weight:600;padding:8px 4px;cursor:pointer;
        transition:.2s;text-align:center;line-height:1.3}
.ac-flt.active{background:rgba(144,64,240,.18);border-color:var(--p);color:var(--p2)}
.ac-flt-cnt{display:inline-block;background:rgba(255,255,255,.08);border-radius:20px;
            font-size:10px;padding:1px 5px;margin-left:2px}
.ac-flt.active .ac-flt-cnt{background:rgba(144,64,240,.3)}
.ac-srch-row{display:flex;gap:8px;padding:10px 16px 4px}
.ac-srch{flex:1;background:var(--bg2);border:1px solid var(--brd);border-radius:12px;
         color:var(--t1);font-size:14px;padding:11px 14px;outline:none;
         transition:border-color .2s;font-family:inherit}
.ac-srch:focus{border-color:var(--p);box-shadow:0 0 0 3px rgba(144,64,240,.14)}
.ac-srch::placeholder{color:var(--t3)}
.ac-exp-btn{background:rgba(0,200,128,.1);border:1px solid rgba(0,200,128,.2);
            border-radius:12px;color:#00C880;font-size:13px;font-weight:600;
            padding:11px 14px;cursor:pointer;transition:.2s;white-space:nowrap;line-height:1}
.ac-exp-btn:active{transform:scale(.96);background:rgba(0,200,128,.2)}
.ac-list{padding:0 16px 20px}
.ac-card{background:linear-gradient(160deg,var(--bg2) 0%,rgba(12,6,32,.7) 100%);
         border:1px solid var(--brd);border-left:3px solid var(--brd2);
         border-radius:14px;padding:14px 16px;margin-bottom:10px;transition:.2s}
.ac-card.pend{border-left-color:#DCA000}
.ac-card.paid{border-left-color:#00C880}
.ac-row-top{display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:5px}
.ac-eur{font-size:24px;font-weight:900;letter-spacing:-.5px;white-space:nowrap;margin-left:10px;flex-shrink:0}
.ac-card.pend .ac-eur{color:#DCA000}
.ac-card.paid .ac-eur{color:#00C880}
.ac-cname{font-size:15px;color:var(--t1);font-weight:700;line-height:1.2}
.ac-cph{font-size:12px;color:#A8D0FF;font-family:monospace;font-weight:600;margin-top:2px}
.ac-ctx{font-size:11px;color:var(--t3);margin-top:7px;line-height:1.6}
.ac-bot{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;
        gap:8px;margin-top:10px;padding-top:10px;border-top:1px solid var(--brd)}
.ac-badge{font-size:9px;font-weight:700;letter-spacing:.1em;padding:3px 9px;border-radius:20px;text-transform:uppercase;white-space:nowrap}
.ac-pend{background:rgba(220,160,0,.12);color:#DCA000;border:1px solid rgba(220,160,0,.3)}
.ac-paid{background:rgba(0,200,128,.1);color:#00C880;border:1px solid rgba(0,200,128,.3)}
.ac-acts{display:flex;gap:6px;align-items:center}
.ac-toggle{background:rgba(144,64,240,.12);border:1px solid rgba(144,64,240,.25);
           border-radius:8px;color:var(--p2);font-size:11px;font-weight:600;
           padding:7px 12px;cursor:pointer;transition:.2s;white-space:nowrap;line-height:1}
.ac-toggle:active{transform:scale(.95);background:rgba(144,64,240,.25)}
.ac-edit{background:rgba(74,144,255,.1);border:1px solid rgba(74,144,255,.2);
         border-radius:8px;color:#6EB5FF;font-size:14px;padding:7px 10px;
         cursor:pointer;transition:.2s;line-height:1}
.ac-edit:active{transform:scale(.95);background:rgba(74,144,255,.2)}
.ac-del{background:rgba(220,60,80,.1);border:1px solid rgba(220,60,80,.2);
        border-radius:8px;color:#E06070;font-size:14px;padding:7px 10px;
        cursor:pointer;transition:.2s;line-height:1}
.ac-del:active{transform:scale(.95);background:rgba(220,60,80,.2)}
.ac-empty{text-align:center;color:var(--t3);padding:50px 20px;font-size:14px}
/* ── Navegación vistas ── */
.ac-view-wrap{display:flex;gap:8px;padding:12px 16px 14px;background:rgba(0,0,0,.2);border-bottom:1px solid var(--brd)}
.ac-vt{flex:1;background:transparent;border:1px solid var(--brd);border-radius:14px;
       color:var(--t3);font-size:9px;font-weight:800;padding:12px 4px 10px;cursor:pointer;
       transition:.18s;text-align:center;letter-spacing:.05em;text-transform:uppercase;
       display:flex;flex-direction:column;align-items:center;gap:5px;line-height:1;
       -webkit-tap-highlight-color:transparent}
.ac-vt .vt-ico{font-size:22px;line-height:1}
.ac-vt.on{background:linear-gradient(135deg,rgba(80,32,168,.35),rgba(144,64,240,.18));
          border-color:var(--p);color:var(--p2);box-shadow:0 2px 12px rgba(144,64,240,.22)}
.ac-vt:active{transform:scale(.95)}
/* ── Cards de cliente ── */
.cl-list{padding:12px 16px 90px;display:flex;flex-direction:column;gap:10px}
.cl-card{background:linear-gradient(160deg,var(--bg2),rgba(10,5,28,.88));
         border:1px solid var(--brd);border-radius:16px;padding:16px;
         cursor:pointer;transition:.18s;position:relative;overflow:hidden;-webkit-tap-highlight-color:transparent}
.cl-card::before{content:'';position:absolute;left:0;top:0;bottom:0;width:3px;border-radius:3px 0 0 3px}
.cl-card.has-pend::before{background:#DCA000}
.cl-card.has-paid::before{background:#00C880}
.cl-card.has-none::before{background:var(--brd2)}
.cl-card:active{transform:scale(.985)}
.cl-name{font-size:16px;font-weight:800;color:var(--t1);line-height:1.2}
.cl-phone{font-size:12px;color:#A8D0FF;font-family:monospace;margin-top:3px;font-weight:600}
.cl-arrow{font-size:18px;color:var(--brd2);flex-shrink:0;margin-left:8px;opacity:.8}
.cl-main-amt{font-size:28px;font-weight:900;letter-spacing:-1px;line-height:1;margin-bottom:3px}
.cl-main-amt.pend{color:#DCA000}
.cl-main-amt.paid{color:#00C880}
.cl-main-amt.zero{color:var(--t3)}
.cl-amt-state{font-size:10px;font-weight:700;text-transform:uppercase;letter-spacing:.1em;margin-bottom:12px}
.cl-amt-state.pend{color:rgba(220,160,0,.7)}
.cl-amt-state.paid{color:rgba(0,200,128,.7)}
.cl-amt-state.zero{color:var(--t3)}
.cl-meta-row{display:flex;align-items:center;gap:8px;flex-wrap:wrap;padding-top:10px;border-top:1px solid rgba(255,255,255,.04)}
.cl-empty{text-align:center;color:var(--t3);padding:60px 20px;font-size:14px;line-height:1.8}
.cl-avatar{width:44px;height:44px;border-radius:14px;display:flex;align-items:center;
           justify-content:center;font-size:15px;font-weight:900;color:#fff;
           flex-shrink:0;letter-spacing:-.3px;text-shadow:0 1px 3px rgba(0,0,0,.3)}
.ac-avatar{width:36px;height:36px;border-radius:11px;display:flex;align-items:center;
           justify-content:center;font-size:12px;font-weight:900;color:#fff;
           flex-shrink:0;letter-spacing:-.2px;text-shadow:0 1px 2px rgba(0,0,0,.3)}
.ficha-hdr-avatar{width:38px;height:38px;border-radius:12px;display:flex;align-items:center;
                  justify-content:center;font-size:13px;font-weight:900;color:#fff;
                  flex-shrink:0;text-shadow:0 1px 2px rgba(0,0,0,.3)}
/* ── Panel ficha (slide desde la derecha) ── */
.ficha-panel{position:fixed;inset:0;background:var(--bg);z-index:150;
             transform:translateX(100%);transition:transform .28s cubic-bezier(.4,0,.2,1);
             display:flex;flex-direction:column;overflow:hidden}
.ficha-panel.open{transform:translateX(0)}
.ficha-hdr{display:flex;align-items:center;gap:10px;padding:16px;
           border-bottom:1px solid var(--brd);flex-shrink:0;
           background:linear-gradient(160deg,#0D0828,#07041A)}
.ficha-back{background:rgba(144,64,240,.12);border:1px solid rgba(144,64,240,.25);
            border-radius:10px;color:var(--p2);font-size:18px;line-height:1;
            padding:7px 12px;cursor:pointer;transition:.2s;flex-shrink:0}
.ficha-back:active{transform:scale(.88)}
.ficha-hdr-info{flex:1;min-width:0}
.ficha-hdr-name{font-size:17px;font-weight:800;color:var(--t1);
                white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.ficha-hdr-phone{font-size:12px;color:#A8D0FF;font-family:monospace;margin-top:2px}
.ficha-edit-btn{background:rgba(74,144,255,.1);border:1px solid rgba(74,144,255,.2);
                border-radius:10px;color:#6EB5FF;font-size:14px;line-height:1;
                padding:8px 12px;cursor:pointer;transition:.2s;flex-shrink:0}
.ficha-edit-btn:active{transform:scale(.9)}
.ficha-body{flex:1;overflow-y:auto;-webkit-overflow-scrolling:touch}
.ficha-mini-hero{padding:14px 16px;background:linear-gradient(175deg,#0D0828,#07041A);
                 border-bottom:1px solid var(--brd);display:flex;gap:10px}
.ficha-cobros-list{padding:10px 16px 90px}
.ficha-cobros-empty{text-align:center;color:var(--t3);padding:50px 20px;font-size:14px;line-height:1.8}
.ficha-fab{position:fixed;bottom:24px;right:20px;width:52px;height:52px;border-radius:16px;
           border:none;z-index:160;background:linear-gradient(135deg,#5020A8,#9030E0);
           color:#fff;font-size:28px;font-weight:300;cursor:pointer;line-height:1;
           box-shadow:0 6px 24px rgba(144,64,240,.5);transition:.2s;
           display:none;align-items:center;justify-content:center}
.ficha-panel.open~.ficha-fab,.ficha-fab.show{display:flex}
.ficha-fab:active{transform:scale(.9)}
/* ── Próximo pago ── */
.fp-section{padding:14px 16px 0}
.fp-section-lbl{font-size:10px;color:var(--t3);text-transform:uppercase;letter-spacing:.12em;font-weight:700;margin-bottom:10px}
.fp-card{border-radius:16px;padding:16px;position:relative;overflow:hidden;border:1px solid var(--brd2)}
.fp-card.fp-upcoming{background:linear-gradient(160deg,rgba(10,30,70,.5),rgba(5,15,40,.8));border-color:rgba(74,144,255,.2)}
.fp-card.fp-soon{background:linear-gradient(160deg,rgba(50,30,0,.5),rgba(30,15,0,.8));border-color:rgba(220,160,0,.2)}
.fp-card.fp-today{background:linear-gradient(160deg,rgba(0,50,30,.5),rgba(0,25,15,.8));border-color:rgba(0,200,128,.25)}
.fp-card.fp-overdue{background:linear-gradient(160deg,rgba(50,10,15,.5),rgba(30,5,8,.8));border-color:rgba(220,60,80,.25)}
.fp-card::before{content:'';position:absolute;top:0;left:0;right:0;height:2px}
.fp-card.fp-upcoming::before{background:linear-gradient(90deg,transparent,#4A90FF,transparent)}
.fp-card.fp-soon::before{background:linear-gradient(90deg,transparent,#DCA000,transparent)}
.fp-card.fp-today::before{background:linear-gradient(90deg,transparent,#00C880,transparent)}
.fp-card.fp-overdue::before{background:linear-gradient(90deg,transparent,#E06070,transparent)}
.fp-top{display:flex;justify-content:space-between;align-items:center;margin-bottom:12px}
.fp-top-lbl{font-size:10px;color:var(--t3);text-transform:uppercase;letter-spacing:.12em;font-weight:700}
.fp-badge{font-size:11px;font-weight:700;padding:4px 10px;border-radius:20px}
.fp-badge.fp-upcoming{background:rgba(74,144,255,.12);color:#6EB5FF;border:1px solid rgba(74,144,255,.2)}
.fp-badge.fp-soon{background:rgba(220,160,0,.14);color:#DCA000;border:1px solid rgba(220,160,0,.22)}
.fp-badge.fp-today{background:rgba(0,200,128,.14);color:#00C880;border:1px solid rgba(0,200,128,.22)}
.fp-badge.fp-overdue{background:rgba(220,60,80,.14);color:#E06070;border:1px solid rgba(220,60,80,.22)}
.fp-date-txt{font-size:17px;font-weight:800;color:var(--t1);margin-bottom:6px;line-height:1.2}
.fp-amount-txt{font-size:30px;font-weight:900;color:var(--p2);letter-spacing:-1px;margin-bottom:4px}
.fp-note-txt{font-size:12px;color:var(--t2);margin-bottom:14px}
.fp-actions{display:flex;gap:8px;flex-wrap:wrap}
.fp-cobrar-btn{flex:2;background:linear-gradient(135deg,#005A3C,#009A60);border:none;
               border-radius:11px;color:#fff;font-size:13px;font-weight:700;
               padding:12px 16px;cursor:pointer;transition:.2s;min-width:0;line-height:1;
               box-shadow:0 3px 12px rgba(0,180,100,.3)}
.fp-cobrar-btn:active{transform:scale(.96)}
.fp-edit-btn2{background:rgba(74,144,255,.1);border:1px solid rgba(74,144,255,.2);
              border-radius:11px;color:#6EB5FF;font-size:13px;font-weight:600;
              padding:12px 14px;cursor:pointer;transition:.2s;line-height:1}
.fp-edit-btn2:active{transform:scale(.96)}
.fp-del-btn{background:rgba(220,60,80,.08);border:1px solid rgba(220,60,80,.15);
            border-radius:11px;color:#E06070;font-size:13px;padding:12px 12px;
            cursor:pointer;transition:.2s;line-height:1}
.fp-del-btn:active{transform:scale(.96)}
.fp-empty-wrap{border:2px dashed rgba(144,64,240,.2);border-radius:16px;
               padding:22px 16px;text-align:center}
.fp-empty-lbl{font-size:13px;color:var(--t3);display:block;margin-bottom:12px;line-height:1.6}
.fp-agenda-btn{background:linear-gradient(135deg,#4020A0,#8030E0);border:none;border-radius:11px;
               color:#fff;font-size:13px;font-weight:700;padding:11px 24px;cursor:pointer;
               transition:.2s;box-shadow:0 3px 14px rgba(144,64,240,.35)}
.fp-agenda-btn:active{transform:scale(.96)}
/* Badge en card de cliente */
.cl-pay-badge{display:inline-block;font-size:9px;font-weight:700;padding:3px 8px;
              border-radius:20px;margin-top:8px;letter-spacing:.05em}
.cl-pay-badge.fp-overdue{background:rgba(220,60,80,.14);color:#E06070;border:1px solid rgba(220,60,80,.2)}
.cl-pay-badge.fp-soon{background:rgba(220,160,0,.12);color:#DCA000;border:1px solid rgba(220,160,0,.18)}
.cl-pay-badge.fp-today{background:rgba(0,200,128,.12);color:#00C880;border:1px solid rgba(0,200,128,.18)}
.cl-pay-badge.fp-upcoming{background:rgba(74,144,255,.1);color:#6EB5FF;border:1px solid rgba(74,144,255,.15)}
/* ── Búsqueda en fichas ── */
.cl-srch-wrap{padding:0 16px 10px}
/* ── Deuda total ── */
.debt-sec{padding:14px 16px 0}
.debt-sec-lbl{font-size:10px;color:var(--t3);text-transform:uppercase;letter-spacing:.12em;font-weight:700;margin-bottom:10px}
.debt-card{background:linear-gradient(160deg,rgba(8,2,24,.88),rgba(4,1,18,1));border:1px solid var(--brd2);border-radius:16px;padding:16px;position:relative;overflow:hidden}
.debt-card::before{content:'';position:absolute;top:0;left:0;right:0;height:2px;background:linear-gradient(90deg,transparent,var(--p),transparent)}
.debt-day-row{display:flex;justify-content:space-between;align-items:center;margin-bottom:10px}
.debt-day-lbl{font-size:11px;color:var(--t3)}
.debt-day-badge{font-size:11px;color:var(--p2);background:rgba(144,64,240,.12);border:1px solid rgba(144,64,240,.2);border-radius:20px;padding:4px 10px;font-weight:700}
.debt-total{font-size:32px;font-weight:900;color:var(--t1);letter-spacing:-1.5px;margin-bottom:12px;line-height:1}
.debt-track{height:8px;background:rgba(255,255,255,.07);border-radius:8px;overflow:hidden;margin-bottom:10px}
.debt-fill{height:100%;background:linear-gradient(90deg,#009A60,#00E085);border-radius:8px;transition:width .7s cubic-bezier(.4,0,.2,1)}
.debt-stats{display:flex;gap:8px;margin-bottom:14px}
.debt-stat{flex:1;text-align:center;background:rgba(255,255,255,.03);border-radius:10px;padding:8px 4px}
.debt-stat-num{font-size:14px;font-weight:800;letter-spacing:-.3px;margin-bottom:2px}
.debt-stat-num.paid{color:#00C880}
.debt-stat-num.remain{color:#E06070}
.debt-stat-num.pct{color:var(--p2)}
.debt-stat-lbl{font-size:9px;color:var(--t3);text-transform:uppercase;letter-spacing:.08em;font-weight:700}
.debt-reg-btn{width:100%;background:linear-gradient(135deg,#4020A0,#8030E0);border:none;border-radius:12px;color:#fff;font-size:14px;font-weight:700;padding:13px;cursor:pointer;transition:.2s;box-shadow:0 3px 14px rgba(144,64,240,.3)}
.debt-reg-btn:active{transform:scale(.97)}
.debt-empty{border:2px dashed rgba(144,64,240,.2);border-radius:16px;padding:20px 16px;text-align:center}
.debt-empty-txt{font-size:13px;color:var(--t3);margin-bottom:12px;line-height:1.6}
.debt-set-btn{background:rgba(144,64,240,.12);border:1px solid rgba(144,64,240,.25);border-radius:11px;color:var(--p2);font-size:13px;font-weight:700;padding:11px 20px;cursor:pointer;transition:.2s}
.debt-set-btn:active{transform:scale(.96)}
.debt-quick-form{display:flex;gap:7px;margin-top:14px;align-items:stretch}
.debt-quick-inp{flex:1;background:rgba(255,255,255,.08);border:1.5px solid rgba(144,64,240,.35);border-radius:12px;color:var(--t1);font-size:20px;font-weight:800;padding:11px 14px;outline:none;min-width:0;transition:border-color .2s;letter-spacing:-.3px}
.debt-quick-inp:focus{border-color:var(--p);box-shadow:0 0 0 3px rgba(144,64,240,.18)}
.debt-quick-inp::placeholder{color:var(--t3);font-size:16px;font-weight:400}
.debt-quick-save{background:linear-gradient(135deg,#4020A0,#8030E0);color:#fff;border:none;border-radius:12px;padding:11px 18px;font-size:14px;font-weight:800;cursor:pointer;white-space:nowrap;flex-shrink:0;box-shadow:0 2px 12px rgba(144,64,240,.3)}
.debt-quick-save:active{transform:scale(.96)}
.debt-cancel-inline{background:none;border:1px solid var(--brd);border-radius:11px;color:var(--t3);font-size:14px;padding:11px 13px;cursor:pointer;flex-shrink:0}
.debt-total-row{display:flex;align-items:center;gap:10px;margin-bottom:12px}
.debt-edit-inline{background:none;border:none;color:rgba(144,64,240,.5);font-size:16px;cursor:pointer;padding:4px 6px;border-radius:7px;transition:.15s;flex-shrink:0;line-height:1}
.debt-edit-inline:hover{color:var(--p2);background:rgba(144,64,240,.1)}
/* ── Botón "Ver ficha" en cobros ── */
.ac-ficha-link{background:rgba(144,64,240,.1);border:1px solid rgba(144,64,240,.2);border-radius:9px;color:var(--p2);font-size:11px;font-weight:600;padding:7px 11px;cursor:pointer;transition:.15s;white-space:nowrap}
.ac-ficha-link:hover{background:rgba(144,64,240,.18)}
/* ── Abonos ── */
.abonos-sec{padding:14px 16px 0}
.abonos-sec-lbl{font-size:10px;color:var(--t3);text-transform:uppercase;letter-spacing:.12em;font-weight:700;margin-bottom:10px}
.abono-add-row{display:flex;gap:7px;padding:10px 0 8px;align-items:stretch}
.abono-amt-inp{flex:1;background:rgba(255,255,255,.07);border:1.5px solid var(--brd);border-radius:11px;color:var(--t1);font-size:15px;padding:10px 11px;outline:none;min-width:0;transition:border-color .2s}
.abono-amt-inp:focus{border-color:var(--p)}
.abono-note-inp{flex:2;background:rgba(255,255,255,.07);border:1.5px solid var(--brd);border-radius:11px;color:var(--t1);font-size:13px;padding:10px 11px;outline:none;min-width:0;transition:border-color .2s}
.abono-note-inp:focus{border-color:var(--p)}
.abono-add-btn{background:linear-gradient(135deg,#4020A0,#8030E0);color:#fff;border:none;border-radius:11px;padding:10px 15px;font-size:13px;font-weight:700;cursor:pointer;white-space:nowrap;flex-shrink:0;box-shadow:0 2px 10px rgba(144,64,240,.3)}
.abono-add-btn:active{transform:scale(.96)}
.abono-list{margin-top:2px}
.abl-wrap{padding-top:2px}
.abl-summary{display:flex;align-items:center;justify-content:space-between;padding:9px 14px;background:rgba(144,64,240,.07);border-radius:12px;margin-bottom:14px;border:1px solid rgba(144,64,240,.12)}
.abl-sum-count{font-size:11px;font-weight:700;color:var(--p2);text-transform:uppercase;letter-spacing:.08em}
.abl-sum-total{font-size:15px;font-weight:900;color:#34D399;letter-spacing:-.3px}
.abl-month-grp{margin-bottom:4px}
.abl-month-hdr{display:flex;align-items:center;gap:8px;margin:10px 0 8px}
.abl-month-line{flex:1;height:1px;background:rgba(144,64,240,.2)}
.abl-month-name{font-size:10px;font-weight:800;color:var(--p2);text-transform:uppercase;letter-spacing:.1em;white-space:nowrap}
.abl-month-amt{font-size:11px;font-weight:800;color:#34D399;white-space:nowrap;padding:2px 7px;background:rgba(52,211,153,.1);border-radius:6px}
.abl-tl{position:relative;padding-left:24px}
.abl-tl::before{content:'';position:absolute;left:5px;top:8px;bottom:8px;width:2px;background:linear-gradient(to bottom,rgba(144,64,240,.45),rgba(144,64,240,.06));border-radius:2px}
.abl-entry{position:relative;padding:8px 0 10px 12px}
.abl-entry+.abl-entry{border-top:1px solid rgba(255,255,255,.04)}
.abl-entry::before{content:'';position:absolute;left:-19px;top:13px;width:10px;height:10px;border-radius:50%;background:var(--p);border:2.5px solid #070714;box-shadow:0 0 0 3px rgba(144,64,240,.2),0 0 8px rgba(144,64,240,.3)}
.abl-entry-top{display:flex;align-items:center;justify-content:space-between;margin-bottom:4px}
.abl-entry-date{font-size:11px;font-weight:600;color:rgba(190,160,255,.6);letter-spacing:.02em}
.abl-entry-main{display:flex;align-items:baseline;justify-content:space-between;gap:8px}
.abl-entry-note{font-size:13px;font-weight:500;color:var(--t2);flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.abl-entry-no-note{font-size:12px;color:rgba(255,255,255,.18);font-style:italic}
.abl-entry-amt{font-size:21px;font-weight:900;color:#34D399;letter-spacing:-.5px;flex-shrink:0;text-shadow:0 0 12px rgba(52,211,153,.35)}
.abl-entry-accum{font-size:10px;color:rgba(144,64,240,.4);text-align:right;margin-top:2px}
.abl-del-btn{background:none;border:none;color:rgba(255,255,255,.15);font-size:15px;cursor:pointer;padding:4px 6px;border-radius:7px;line-height:1;flex-shrink:0;transition:.15s}
.abl-del-btn:active{color:#ff5555;background:rgba(255,68,68,.14)}
.abl-empty{text-align:center;padding:28px 0 18px;color:var(--t3);font-size:13px;line-height:1.6}
.abl-empty-ico{font-size:30px;display:block;margin-bottom:8px;opacity:.35}
/* ── Confirmación eliminar — bottom sheet ── */
#del-confirm-ov{position:fixed;inset:0;background:rgba(0,0,0,.55);backdrop-filter:blur(3px);-webkit-backdrop-filter:blur(3px);z-index:9000;opacity:0;pointer-events:none;transition:opacity .22s ease}
#del-confirm-ov.open{opacity:1;pointer-events:auto}
#del-confirm-sheet{position:fixed;bottom:0;left:0;right:0;max-width:520px;margin:0 auto;background:linear-gradient(175deg,#130930,#0A0520);border-radius:26px 26px 0 0;border-top:1px solid rgba(220,60,80,.22);padding:28px 22px 40px;z-index:9001;transform:translateY(110%);transition:transform .34s cubic-bezier(.32,1.18,.56,1)}
#del-confirm-sheet.open{transform:translateY(0)}
.dc-drag{width:36px;height:4px;border-radius:2px;background:rgba(255,255,255,.12);margin:0 auto 22px}
.dc-ico-wrap{width:56px;height:56px;border-radius:18px;background:rgba(220,60,80,.1);border:1px solid rgba(220,60,80,.2);display:flex;align-items:center;justify-content:center;font-size:24px;margin:0 auto 16px}
.dc-title{font-size:18px;font-weight:800;color:#fff;text-align:center;margin-bottom:7px;letter-spacing:-.3px;line-height:1.25}
.dc-sub{font-size:13px;color:rgba(255,255,255,.4);text-align:center;margin-bottom:26px;line-height:1.5}
.dc-btns{display:flex;gap:10px}
.dc-btn-cancel{flex:1;padding:15px;border-radius:15px;border:1.5px solid rgba(144,64,240,.28);background:rgba(144,64,240,.07);color:var(--p2);font-size:15px;font-weight:700;cursor:pointer;transition:.15s;-webkit-tap-highlight-color:transparent}
.dc-btn-cancel:active{background:rgba(144,64,240,.16);transform:scale(.97)}
.dc-btn-del{flex:1;padding:15px;border-radius:15px;border:none;background:linear-gradient(135deg,#8B1A2A,#C83050,#E04060);color:#fff;font-size:15px;font-weight:800;cursor:pointer;box-shadow:0 4px 18px rgba(220,60,80,.38);transition:.15s;letter-spacing:-.2px;-webkit-tap-highlight-color:transparent}
.dc-btn-del:active{transform:scale(.96);box-shadow:0 2px 8px rgba(220,60,80,.22)}
/* ── Notas cliente ── */
.notes-sec{padding:14px 16px 0}
.notes-sec-lbl{font-size:10px;color:var(--t3);text-transform:uppercase;letter-spacing:.12em;font-weight:700;margin-bottom:8px}
.notes-ta{width:100%;background:var(--bg2);border:1px solid var(--brd);border-radius:12px;color:var(--t1);font-size:13px;padding:12px 14px;outline:none;resize:none;font-family:inherit;line-height:1.55;min-height:72px;transition:border-color .2s,box-shadow .2s;box-sizing:border-box}
.notes-ta:focus{border-color:var(--p);box-shadow:0 0 0 3px rgba(144,64,240,.14)}
.notes-ta::placeholder{color:var(--t3)}
.notes-save-row{display:flex;justify-content:flex-end;margin-top:8px}
.notes-save-btn{background:rgba(144,64,240,.12);border:1px solid rgba(144,64,240,.25);border-radius:9px;color:var(--p2);font-size:12px;font-weight:700;padding:9px 18px;cursor:pointer;transition:.2s}
.notes-save-btn:active{transform:scale(.96)}
.ficha-sec-div{height:1px;background:var(--brd);margin:14px 16px 0}
/* ── Agenda de cobros ── */
.agenda-hero{padding:16px 16px 12px;background:linear-gradient(160deg,#080220,#040112);border-bottom:1px solid var(--brd)}
.agenda-title{font-size:18px;font-weight:900;color:var(--t1);letter-spacing:-.5px;margin-bottom:12px}
.agenda-stats{display:flex;gap:8px}
.agenda-stat{flex:1;padding:10px 8px;border-radius:12px;border:1px solid;text-align:center}
.agenda-stat.overdue{background:rgba(220,60,80,.08);border-color:rgba(220,60,80,.2)}
.agenda-stat.today{background:rgba(0,200,128,.07);border-color:rgba(0,200,128,.18)}
.agenda-stat.soon{background:rgba(220,160,0,.07);border-color:rgba(220,160,0,.18)}
.agenda-stat.upcoming{background:rgba(74,144,255,.07);border-color:rgba(74,144,255,.18)}
.agenda-stat-n{font-size:22px;font-weight:900;letter-spacing:-.5px}
.agenda-stat.overdue .agenda-stat-n{color:#E06070}
.agenda-stat.today .agenda-stat-n{color:#00C880}
.agenda-stat.soon .agenda-stat-n{color:#DCA000}
.agenda-stat.upcoming .agenda-stat-n{color:#6EB5FF}
.agenda-stat-l{font-size:9px;color:var(--t3);font-weight:700;text-transform:uppercase;letter-spacing:.06em;margin-top:2px}
.agenda-sec{padding:14px 16px 0}
.agenda-sec-hdr{font-size:11px;font-weight:800;text-transform:uppercase;letter-spacing:.12em;margin-bottom:10px;padding-bottom:8px;border-bottom:1px solid var(--brd)}
.agenda-sec-hdr.overdue{color:#E06070}
.agenda-sec-hdr.today{color:#00C880}
.agenda-sec-hdr.soon{color:#DCA000}
.agenda-sec-hdr.upcoming{color:#6EB5FF}
.agenda-card{background:linear-gradient(160deg,var(--bg2),rgba(8,4,20,.9));border:1px solid var(--brd);border-radius:14px;padding:14px;margin-bottom:10px;position:relative;overflow:hidden;transition:.18s;-webkit-tap-highlight-color:transparent}
.agenda-card.overdue{border-color:rgba(220,60,80,.25);background:linear-gradient(160deg,rgba(50,10,15,.5),rgba(20,4,8,.92))}
.agenda-card.today{border-color:rgba(0,200,128,.25);background:linear-gradient(160deg,rgba(0,50,30,.4),rgba(0,20,12,.92))}
.agenda-card.soon{border-color:rgba(220,160,0,.2);background:linear-gradient(160deg,rgba(50,30,0,.4),rgba(20,12,0,.92))}
.agenda-card.upcoming{border-color:rgba(74,144,255,.2)}
.agenda-card::before{content:'';position:absolute;top:0;left:0;bottom:0;width:3px}
.agenda-card.overdue::before{background:#E06070}
.agenda-card.today::before{background:#00C880}
.agenda-card.soon::before{background:#DCA000}
.agenda-card.upcoming::before{background:#6EB5FF}
.agenda-card:active{transform:scale(.985)}
.ag-top{display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:6px}
.ag-name{font-size:15px;font-weight:800;color:var(--t1)}
.ag-badge{font-size:11px;font-weight:700;padding:4px 10px;border-radius:20px;white-space:nowrap}
.ag-badge.overdue{background:rgba(220,60,80,.14);color:#E06070;border:1px solid rgba(220,60,80,.22)}
.ag-badge.today{background:rgba(0,200,128,.14);color:#00C880;border:1px solid rgba(0,200,128,.22)}
.ag-badge.soon{background:rgba(220,160,0,.14);color:#DCA000;border:1px solid rgba(220,160,0,.22)}
.ag-badge.upcoming{background:rgba(74,144,255,.12);color:#6EB5FF;border:1px solid rgba(74,144,255,.2)}
.ag-phone{font-size:11px;color:#A8D0FF;font-family:monospace;margin-bottom:8px}
.ag-row{display:flex;justify-content:space-between;align-items:center;margin-bottom:4px}
.ag-amount{font-size:22px;font-weight:900;color:var(--p2);letter-spacing:-.5px}
.ag-date{font-size:11px;color:var(--t2);text-align:right}
.ag-note{font-size:11px;color:var(--t2);margin-bottom:12px}
.ag-actions{display:flex;gap:8px;margin-top:12px}
.ag-cobrar{flex:2;background:linear-gradient(135deg,#005A3C,#009A60);border:none;border-radius:10px;color:#fff;font-size:13px;font-weight:700;padding:12px;cursor:pointer;transition:.2s;box-shadow:0 2px 10px rgba(0,180,100,.25);min-height:44px}
.ag-cobrar:active{transform:scale(.96)}
.ag-ficha{flex:1;background:rgba(144,64,240,.1);border:1px solid rgba(144,64,240,.2);border-radius:10px;color:var(--p2);font-size:12px;font-weight:600;padding:12px 10px;cursor:pointer;transition:.2s;text-align:center;min-height:44px}
.ag-ficha:active{transform:scale(.96)}
.agenda-empty{text-align:center;padding:50px 20px;color:var(--t3);font-size:14px;line-height:1.9}
.agenda-bottom-pad{height:80px}
/* ── Modal agenda ── */
.sch-overlay{position:fixed;inset:0;background:rgba(0,0,0,.78);z-index:400;
             display:flex;align-items:flex-end;justify-content:center;
             backdrop-filter:blur(6px);-webkit-backdrop-filter:blur(6px)}
.sch-modal{background:linear-gradient(160deg,#0E0828,#07041A);
           border:1px solid var(--brd2);border-radius:24px 24px 0 0;
           padding:10px 0 0;width:100%;max-width:520px;max-height:88vh;overflow-y:auto}
/* ── Modal cliente ── */
.cl-overlay{position:fixed;inset:0;background:rgba(0,0,0,.72);z-index:300;
            display:flex;align-items:flex-end;justify-content:center;
            backdrop-filter:blur(5px);-webkit-backdrop-filter:blur(5px)}
.cl-modal{background:linear-gradient(160deg,#0E0828,#07041A);
          border:1px solid var(--brd2);border-radius:24px 24px 0 0;
          padding:10px 0 0;width:100%;max-width:520px;max-height:88vh;overflow-y:auto}
/* Modal contabilidad */
.ac-overlay{position:fixed;inset:0;background:rgba(0,0,0,.72);z-index:200;
            display:flex;align-items:flex-end;justify-content:center;
            backdrop-filter:blur(5px);-webkit-backdrop-filter:blur(5px)}
.ac-modal{background:linear-gradient(160deg,#0E0828 0%,#07041A 100%);
          border:1px solid var(--brd2);border-radius:24px 24px 0 0;
          padding:10px 0 0;width:100%;max-width:520px;max-height:92vh;overflow-y:auto}
.ac-drag{width:40px;height:4px;background:var(--brd2);border-radius:4px;margin:0 auto 20px}
.ac-modal-title{font-size:18px;font-weight:800;color:var(--p2);margin-bottom:22px;text-align:center;padding:0 24px}
.ac-field{padding:0 24px}
.ac-lbl{display:block;font-size:10px;color:var(--p2);letter-spacing:.12em;
        text-transform:uppercase;font-weight:700;margin-bottom:7px}
.ac-inp{width:100%;background:var(--bg2);border:1px solid var(--brd);border-radius:12px;
        color:var(--t1);font-size:16px;padding:14px 16px;outline:none;
        margin-bottom:16px;transition:border-color .2s,box-shadow .2s;
        font-family:inherit;-webkit-appearance:none}
.ac-inp:focus{border-color:var(--p);box-shadow:0 0 0 3px rgba(144,64,240,.14)}
.ac-inp::placeholder{color:var(--t3)}
.ac-modal-btns{display:flex;gap:10px;padding:8px 24px 36px}
.ac-cancel{flex:1;background:transparent;border:1px solid var(--brd2);border-radius:12px;
           color:var(--t2);font-size:14px;font-weight:600;padding:15px;cursor:pointer;transition:.2s}
.ac-cancel:active{background:rgba(144,64,240,.08)}
.ac-save{flex:2;background:linear-gradient(135deg,#6030C0,#A040FF);border:none;
         border-radius:12px;color:#fff;font-size:14px;font-weight:700;
         padding:15px;cursor:pointer;box-shadow:0 4px 20px rgba(144,64,240,.3);transition:.2s}
.ac-save:active{transform:scale(.97);opacity:.9}
@media(max-width:480px){
  .hdr{padding:10px 12px;gap:8px}
  .hdr p{display:none}
  .hdr h1{font-size:14px}
  .badge{font-size:11px;padding:4px 10px}
  .logout{padding:6px 8px;font-size:11px}
  .tab{padding:8px 13px;font-size:12px}
  .sect{margin:0 10px}
  .srch{padding:12px 12px 8px}
  .days-wrap{padding:4px 8px 16px}
  .day-hdr{padding:12px 13px}
  .cc{padding:9px 13px}
  .ac-eur{font-size:17px}
  .ac-toggle{padding:7px 8px;font-size:10px}
  .ac-edit{padding:7px 8px}
  .ac-del{padding:7px 8px}
}
/* ── Deudas tab ── */
/* ── Deudas nav ── */
.du-nav{padding:10px 14px 12px;background:transparent;border-bottom:1px solid rgba(255,255,255,.07)}
.du-nav-inner{display:flex;background:rgba(255,255,255,.05);border:1px solid rgba(255,255,255,.08);
              border-radius:16px;padding:3px;gap:0}
.du-nav-btn{flex:1;background:transparent;border:none;border-radius:13px;
            color:rgba(255,255,255,.4);font-size:12px;font-weight:700;padding:10px;
            cursor:pointer;transition:.2s;text-align:center;letter-spacing:.05em;
            text-transform:uppercase;-webkit-tap-highlight-color:transparent;font-family:inherit;
            display:flex;align-items:center;justify-content:center;gap:5px}
.du-nav-btn.on{background:linear-gradient(135deg,#4A18A0,#8828D8);color:#fff;
               box-shadow:0 3px 12px rgba(144,64,240,.5)}
.du-nav-btn .ti{font-size:18px;filter:drop-shadow(0 0 4px rgba(176,96,255,.35))}
.du-nav-btn.on .ti{filter:drop-shadow(0 0 10px rgba(200,128,255,.9));transform:scale(1.18)}
/* ── Deudas lista ── */
.du-list{padding:10px 14px 90px;display:flex;flex-direction:column;gap:10px}
/* ── Deudas cards ── */
.du-card{background:linear-gradient(145deg,#0D0825 0%,#070418 100%);
         border:1px solid rgba(255,255,255,.08);border-radius:22px;
         padding:16px 18px;cursor:pointer;
         transition:transform .15s,box-shadow .15s;
         -webkit-tap-highlight-color:transparent;
         display:flex;align-items:center;gap:14px;
         box-shadow:0 3px 16px rgba(0,0,0,.4)}
.du-card:active{transform:scale(.973);box-shadow:0 1px 6px rgba(0,0,0,.2)}
.du-card.has-debt{border-color:rgba(220,160,0,.2);border-left:3px solid #DCA000}
.du-card.saldado{border-color:rgba(0,200,128,.18);border-left:3px solid #00C880}
.du-avatar{width:50px;height:50px;border-radius:50%;
           display:flex;align-items:center;justify-content:center;
           font-size:17px;font-weight:900;color:#fff;flex-shrink:0;
           text-shadow:0 1px 4px rgba(0,0,0,.35)}
.du-info{flex:1;min-width:0}
.du-name{font-size:16px;font-weight:800;color:var(--t1);line-height:1.2;
         white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.du-phone{font-size:12px;color:rgba(168,208,255,.65);font-family:monospace;margin-top:2px;font-weight:500}
.du-right{display:flex;flex-direction:column;align-items:flex-end;gap:4px;flex-shrink:0;min-width:95px}
.du-pend{font-size:22px;font-weight:900;letter-spacing:-.8px;line-height:1;text-align:right}
.du-pend.has-debt{color:#DCA000}
.du-pend.saldado{color:#00C880;font-size:15px;font-weight:700}
.du-pend-lbl{font-size:9px;text-transform:uppercase;letter-spacing:.12em;font-weight:700;
             color:rgba(255,255,255,.3);text-align:right}
.du-bar-wrap{width:85px;margin-top:1px}
.du-bar-track{height:5px;background:rgba(255,255,255,.08);border-radius:5px;overflow:hidden}
.du-bar-fill{height:100%;background:linear-gradient(90deg,var(--p),#00C880);
             border-radius:5px;transition:width .5s cubic-bezier(.4,0,.2,1)}
.du-next-badge{font-size:9px;color:var(--p2);background:rgba(144,64,240,.14);
               border:1px solid rgba(144,64,240,.28);border-radius:20px;
               padding:3px 9px;font-weight:700;white-space:nowrap;text-align:center;
               max-width:95px;overflow:hidden;text-overflow:ellipsis}
.du-next-badge.overdue{color:#E06070;background:rgba(220,60,80,.13);border-color:rgba(220,60,80,.32)}
.du-next-badge.today{color:#00C880;background:rgba(0,200,128,.1);border-color:rgba(0,200,128,.32)}
.du-next-badge.soon{color:#DCA000;background:rgba(220,160,0,.1);border-color:rgba(220,160,0,.28)}
.du-card-notes{font-size:11px;color:rgba(255,255,255,.3);margin-top:3px;
               white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:160px}
.du-empty{text-align:center;color:rgba(255,255,255,.3);padding:70px 20px;font-size:14px;line-height:2}
.du-fab{position:fixed;bottom:24px;right:20px;width:56px;height:56px;border-radius:18px;
        border:none;background:linear-gradient(135deg,#4A18A0,#8828D8);color:#fff;
        font-size:28px;cursor:pointer;line-height:1;z-index:50;
        box-shadow:0 6px 28px rgba(144,64,240,.6),0 0 0 1px rgba(144,64,240,.25);
        transition:.2s;display:flex;align-items:center;justify-content:center}
.du-fab:active{transform:scale(.88);box-shadow:0 3px 12px rgba(144,64,240,.4)}
/* ── Deudas summary hero ── */
.du-summary{margin:12px 14px 0;
            background:linear-gradient(145deg,rgba(80,32,168,.18),rgba(8,4,20,.96));
            border:1px solid rgba(144,64,240,.25);border-radius:22px;
            padding:18px 20px;display:flex;flex-direction:column;gap:14px;
            box-shadow:0 4px 20px rgba(144,64,240,.12)}
.du-sum-top{display:flex;align-items:center;gap:14px}
.du-sum-icon{font-size:28px;line-height:1;flex-shrink:0;
             filter:drop-shadow(0 0 10px rgba(220,160,0,.5))}
.du-sum-main{flex:1;min-width:0}
.du-sum-total{font-size:32px;font-weight:900;letter-spacing:-1.5px;line-height:1}
.du-sum-total.has-debt{color:#DCA000}
.du-sum-total.saldado{color:#00C880}
.du-sum-label{font-size:9px;text-transform:uppercase;letter-spacing:.14em;
              font-weight:700;color:rgba(255,255,255,.32);margin-top:4px}
.du-sum-pct{font-size:26px;font-weight:900;color:#00C880;
            letter-spacing:-1px;line-height:1;flex-shrink:0;text-align:right}
.du-sum-pct-lbl{font-size:9px;text-transform:uppercase;letter-spacing:.1em;
                font-weight:700;color:rgba(0,200,128,.5);margin-top:4px;text-align:right}
.du-sum-bar-track{height:6px;background:rgba(255,255,255,.08);border-radius:6px;overflow:hidden}
.du-sum-bar-fill{height:100%;background:linear-gradient(90deg,#6020C0,#00C880);
                 border-radius:6px;transition:width .8s cubic-bezier(.4,0,.2,1)}
.du-sum-stats{display:flex;border-top:1px solid rgba(255,255,255,.07);padding-top:12px;gap:0}
.du-sum-stat{flex:1;text-align:center;padding:0 6px}
.du-sum-stat:not(:last-child){border-right:1px solid rgba(255,255,255,.07)}
.du-sum-stat-val{font-size:13px;font-weight:800;color:rgba(255,255,255,.85);line-height:1}
.du-sum-stat-lbl{font-size:9px;text-transform:uppercase;letter-spacing:.1em;
                 color:rgba(255,255,255,.28);font-weight:700;margin-top:4px}
/* ── Deudas search ── */
.du-srch-wrap{padding:10px 14px 6px}
.du-srch{width:100%;background:rgba(255,255,255,.04);border:1px solid rgba(255,255,255,.09);
         border-radius:16px;padding:12px 16px;color:var(--t1);font-size:14px;
         outline:none;box-sizing:border-box;-webkit-appearance:none;transition:border-color .2s,background .2s}
.du-srch::placeholder{color:rgba(255,255,255,.25)}
.du-srch:focus{border-color:rgba(144,64,240,.5);background:rgba(144,64,240,.07)}
.du-srch::-webkit-search-cancel-button{-webkit-appearance:none}
/* ── Ficha panel ── */
.du-fp{position:fixed;inset:0;background:#070418;z-index:150;
       transform:translateX(100%);transition:transform .3s cubic-bezier(.4,0,.2,1);
       display:flex;flex-direction:column;overflow:hidden}
.du-fp.open{transform:translateX(0)}
.du-fp-hdr{display:flex;align-items:center;gap:10px;padding:16px 18px;
           border-bottom:1px solid rgba(255,255,255,.07);flex-shrink:0;
           background:linear-gradient(160deg,#100930,#060318)}
.du-fp-back{background:rgba(255,255,255,.07);border:1px solid rgba(255,255,255,.12);
            border-radius:12px;color:rgba(255,255,255,.8);font-size:18px;line-height:1;
            padding:8px 14px;cursor:pointer;transition:.2s;flex-shrink:0}
.du-fp-back:active{transform:scale(.88)}
.du-fp-hdr-info{flex:1;min-width:0}
.du-fp-hdr-name{font-size:17px;font-weight:800;color:#fff;
                white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.du-fp-hdr-phone{font-size:12px;color:rgba(168,208,255,.65);font-family:monospace;margin-top:2px}
.du-fp-edit-btn{
  position:relative;overflow:hidden;
  display:flex;align-items:center;gap:7px;
  background:linear-gradient(135deg,#1848C0 0%,#3A7EF0 55%,#58A0FF 100%);
  border:none;border-radius:16px;
  color:#fff;font-size:12px;font-weight:800;letter-spacing:.04em;
  padding:11px 18px;cursor:pointer;flex-shrink:0;
  box-shadow:0 4px 18px rgba(48,120,240,.55),
             0 0 0 1px rgba(100,170,255,.2),
             inset 0 1px 0 rgba(255,255,255,.22);
  transition:all .18s cubic-bezier(.4,0,.2,1);
  -webkit-tap-highlight-color:transparent}
.du-fp-edit-btn::after{
  content:'';position:absolute;top:0;left:-80%;width:50%;height:100%;
  background:linear-gradient(90deg,transparent,rgba(255,255,255,.18),transparent);
  transform:skewX(-18deg);pointer-events:none}
.du-fp-edit-btn:active{transform:scale(.90);
  box-shadow:0 2px 8px rgba(48,120,240,.35),inset 0 1px 0 rgba(255,255,255,.12)}
.du-fp-edit-ico{font-size:15px;line-height:1;filter:drop-shadow(0 1px 2px rgba(0,0,0,.3))}
.du-fp-del-btn{
  display:flex;align-items:center;justify-content:center;
  width:42px;height:42px;flex-shrink:0;
  background:rgba(220,60,80,.1);
  border:1px solid rgba(220,60,80,.22);border-radius:14px;
  color:#E06878;font-size:17px;cursor:pointer;
  transition:all .18s ease;
  -webkit-tap-highlight-color:transparent}
.du-fp-del-btn:active{background:rgba(220,60,80,.22);transform:scale(.88)}
.du-fp-del-btn.confirming{background:rgba(220,60,80,.25);border-color:rgba(220,60,80,.55);
  color:#FF6070;box-shadow:0 2px 12px rgba(220,60,80,.35)}
.du-fp-body{flex:1;overflow-y:auto;-webkit-overflow-scrolling:touch}
.du-fp-hero{padding:22px 18px 18px;background:linear-gradient(175deg,#100930,#060318);
            border-bottom:1px solid rgba(255,255,255,.07)}
.du-fp-pend{font-size:50px;font-weight:900;letter-spacing:-3px;line-height:1;margin-bottom:4px}
.du-fp-pend.has-debt{color:#DCA000}
.du-fp-pend.saldado{color:#00C880;font-size:34px}
.du-fp-pend-lbl{font-size:10px;text-transform:uppercase;letter-spacing:.14em;
                font-weight:700;color:rgba(255,255,255,.35);margin-bottom:14px}
.du-fp-debt-row{display:flex;margin-bottom:14px;
                background:rgba(255,255,255,.05);border:1px solid rgba(255,255,255,.08);
                border-radius:16px;overflow:hidden}
.du-fp-debt-item{flex:1;padding:12px 10px;text-align:center}
.du-fp-debt-item:not(:last-child){border-right:1px solid rgba(255,255,255,.07)}
.du-fp-debt-num{font-size:14px;font-weight:800;color:#fff}
.du-fp-debt-lbl{font-size:9px;text-transform:uppercase;letter-spacing:.1em;
                color:rgba(255,255,255,.35);font-weight:700;margin-top:3px}
.du-fp-bar-track{height:7px;background:rgba(255,255,255,.08);border-radius:7px;
                 overflow:hidden;margin-top:2px}
.du-fp-bar-fill{height:100%;background:linear-gradient(90deg,var(--p),#00C880);
                border-radius:7px;transition:width .7s cubic-bezier(.4,0,.2,1)}
.du-fp-sec{padding:16px 18px 0}
.du-fp-sec-lbl{font-size:10px;color:rgba(255,255,255,.35);text-transform:uppercase;
               letter-spacing:.14em;font-weight:700;margin-bottom:10px}
.du-fp-abono-row{display:flex;gap:8px;margin-bottom:10px;align-items:stretch}
.du-fp-cobrar-btn{width:100%;background:linear-gradient(135deg,#005A3C,#00A860);
                  border:none;border-radius:14px;color:#fff;font-size:14px;
                  font-weight:700;padding:16px;cursor:pointer;transition:.2s;
                  box-shadow:0 4px 18px rgba(0,180,100,.35);margin-top:4px;font-family:inherit}
.du-fp-cobrar-btn:active{transform:scale(.96)}
.du-fp-next-card{border-radius:18px;padding:16px 18px;border:1px solid;
                 position:relative;overflow:hidden;margin-bottom:10px}
.du-fp-next-card.upcoming{background:linear-gradient(145deg,rgba(10,25,65,.8),rgba(5,12,40,.95));
                           border-color:rgba(74,144,255,.22)}
.du-fp-next-card.soon{background:linear-gradient(145deg,rgba(45,28,0,.8),rgba(28,14,0,.95));
                      border-color:rgba(220,160,0,.24)}
.du-fp-next-card.overdue{background:linear-gradient(145deg,rgba(45,8,14,.8),rgba(28,4,8,.95));
                         border-color:rgba(220,60,80,.3)}
.du-fp-next-card.today{background:linear-gradient(145deg,rgba(0,45,28,.8),rgba(0,22,14,.95));
                       border-color:rgba(0,200,128,.3)}
.du-fp-next-lbl{font-size:9px;text-transform:uppercase;letter-spacing:.12em;font-weight:700;
                color:rgba(255,255,255,.35);margin-bottom:4px}
.du-fp-next-date{font-size:12px;color:rgba(255,255,255,.55);margin-bottom:3px}
.du-fp-next-amt{font-size:28px;font-weight:900;color:var(--p2);letter-spacing:-1px;margin-bottom:4px}
.du-fp-next-note{font-size:12px;color:rgba(255,255,255,.4);margin-bottom:12px}
.du-fp-next-actions{display:flex;gap:8px}
.du-fp-next-cobrar{flex:2;background:linear-gradient(135deg,#005A3C,#00A860);border:none;
                   border-radius:12px;color:#fff;font-size:13px;font-weight:700;
                   padding:11px 14px;cursor:pointer;transition:.2s;min-width:0;
                   box-shadow:0 2px 10px rgba(0,180,100,.3);font-family:inherit}
.du-fp-next-cobrar:active{transform:scale(.96)}
.du-fp-next-edit{background:rgba(74,144,255,.1);border:1px solid rgba(74,144,255,.22);
                 border-radius:12px;color:#6EB5FF;font-size:13px;padding:11px 13px;
                 cursor:pointer;transition:.2s}
.du-fp-next-del{background:rgba(220,60,80,.08);border:1px solid rgba(220,60,80,.2);
                border-radius:12px;color:#E06070;font-size:13px;padding:11px 13px;
                cursor:pointer;transition:.2s}
.du-fp-sched-btn{background:rgba(144,64,240,.1);border:1px solid rgba(144,64,240,.24);
                 border-radius:16px;color:var(--p2);font-size:13px;font-weight:700;
                 padding:14px 16px;cursor:pointer;transition:.2s;width:100%;
                 text-align:center;font-family:inherit}
.du-fp-sched-btn:active{transform:scale(.96)}
.du-fp-sec-div{height:1px;background:rgba(255,255,255,.07);margin:14px 18px 0}
.du-fp-notes{margin:12px 18px 0;padding:12px 16px;
             background:rgba(255,255,255,.04);border:1px solid rgba(255,255,255,.08);
             border-radius:14px;font-size:12px;color:rgba(255,255,255,.45);line-height:1.6}
/* ── Agenda Deudas ── */
.du-ag-wrap{padding:10px 14px 90px}
.du-ag-grp{margin-bottom:20px}
.du-ag-grp-hdr{font-size:10px;font-weight:800;text-transform:uppercase;letter-spacing:.14em;
               margin-bottom:10px;padding-bottom:8px;border-bottom:1px solid rgba(255,255,255,.08);
               display:flex;align-items:center;gap:8px}
.du-ag-grp-hdr.overdue{color:#E06070}
.du-ag-grp-hdr.today{color:#00C880}
.du-ag-grp-hdr.soon{color:#DCA000}
.du-ag-grp-hdr.upcoming{color:#6EB5FF}
.du-ag-grp-hdr.noschedule{color:rgba(255,255,255,.3)}
.ag-em{font-size:28px;line-height:1;text-transform:none;letter-spacing:0;flex-shrink:0;display:inline-block}
.du-ag-grp-hdr.overdue .ag-em{filter:drop-shadow(0 0 10px rgba(240,80,90,.85))}
.du-ag-grp-hdr.today .ag-em{filter:drop-shadow(0 0 10px rgba(0,230,150,.85))}
.du-ag-grp-hdr.soon .ag-em{filter:drop-shadow(0 0 10px rgba(240,180,0,.85))}
.du-ag-grp-hdr.upcoming .ag-em{filter:drop-shadow(0 0 10px rgba(100,170,255,.85))}
.du-ag-item{background:linear-gradient(145deg,#0D0825,#070418);
            border:1px solid rgba(255,255,255,.08);border-radius:20px;
            padding:14px 16px;margin-bottom:10px;display:flex;align-items:center;gap:12px;
            -webkit-tap-highlight-color:transparent;box-shadow:0 2px 10px rgba(0,0,0,.3)}
.du-ag-item.overdue{border-color:rgba(220,60,80,.24);border-left:3px solid #E06070}
.du-ag-item.today{border-color:rgba(0,200,128,.24);border-left:3px solid #00C880}
.du-ag-item.soon{border-color:rgba(220,160,0,.2);border-left:3px solid #DCA000}
.du-ag-info{flex:1;min-width:0}
.du-ag-name{font-size:15px;font-weight:800;color:#fff}
.du-ag-phone{font-size:11px;color:rgba(168,208,255,.6);font-family:monospace;margin-top:2px}
.du-ag-date{font-size:11px;color:rgba(255,255,255,.4);margin-top:4px}
.du-ag-amt{font-size:22px;font-weight:900;color:var(--p2);flex-shrink:0;letter-spacing:-.8px}
.du-ag-cobrar{background:linear-gradient(135deg,#005A3C,#00A860);border:none;
              border-radius:12px;color:#fff;font-size:12px;font-weight:700;
              padding:11px 14px;cursor:pointer;transition:.2s;white-space:nowrap;
              box-shadow:0 2px 8px rgba(0,180,100,.28);flex-shrink:0;font-family:inherit}
.du-ag-cobrar:active{transform:scale(.96)}
.du-ag-empty{text-align:center;padding:50px 20px;color:rgba(255,255,255,.3);font-size:14px;line-height:2}
/* ── Agenda banner resumen ── */
.du-ag-banner{margin:12px 14px 16px;
              background:linear-gradient(145deg,rgba(74,24,160,.12),rgba(8,4,20,.96));
              border:1px solid rgba(144,64,240,.2);border-radius:20px;
              padding:14px 18px;display:flex;align-items:center;gap:12px}
.du-ag-banner-ico{font-size:22px;line-height:1;filter:drop-shadow(0 0 8px rgba(144,64,240,.5));flex-shrink:0}
.du-ag-banner-main{flex:1;min-width:0}
.du-ag-banner-total{font-size:26px;font-weight:900;color:var(--p2);letter-spacing:-1px;line-height:1}
.du-ag-banner-lbl{font-size:9px;text-transform:uppercase;letter-spacing:.12em;
                  font-weight:700;color:rgba(255,255,255,.28);margin-top:3px}
.du-ag-banner-right{text-align:right;flex-shrink:0}
.du-ag-banner-num{font-size:26px;font-weight:900;color:rgba(255,255,255,.65);line-height:1;letter-spacing:-.5px}
.du-ag-banner-num-lbl{font-size:9px;text-transform:uppercase;letter-spacing:.1em;
                      font-weight:700;color:rgba(255,255,255,.25);margin-top:3px}
/* ── Agenda group header extras ── */
.du-ag-grp-hdr-sum{font-size:11px;font-weight:800;letter-spacing:-.3px;
                   text-transform:none;margin-left:auto;padding-right:4px;opacity:.85}
.du-ag-grp-hdr.overdue .du-ag-grp-hdr-sum{color:#E06070}
.du-ag-grp-hdr.today .du-ag-grp-hdr-sum{color:#00C880}
.du-ag-grp-hdr.soon .du-ag-grp-hdr-sum{color:#DCA000}
.du-ag-grp-hdr.upcoming .du-ag-grp-hdr-sum{color:#6EB5FF}
.du-ag-grp-hdr-cnt{background:rgba(255,255,255,.08);border-radius:20px;
                   padding:1px 7px;font-size:9px;font-weight:900;letter-spacing:0;text-transform:none}
/* ── Agenda item mejoras ── */
.du-ag-av{width:40px;height:40px;border-radius:50%;display:flex;align-items:center;
          justify-content:center;font-size:14px;font-weight:900;color:#fff;
          flex-shrink:0;text-shadow:0 1px 3px rgba(0,0,0,.35)}
.du-ag-right{display:flex;flex-direction:column;align-items:flex-end;gap:4px;flex-shrink:0}
.du-ag-days{font-size:9px;font-weight:800;text-transform:uppercase;letter-spacing:.07em;
            padding:2px 7px;border-radius:20px;white-space:nowrap}
.du-ag-days.overdue{background:rgba(220,60,80,.13);color:#E06878;border:1px solid rgba(220,60,80,.22)}
.du-ag-days.today{background:rgba(0,200,128,.1);color:#00C880;border:1px solid rgba(0,200,128,.22)}
.du-ag-days.soon{background:rgba(220,160,0,.1);color:#DCA000;border:1px solid rgba(220,160,0,.2)}
.du-ag-days.upcoming{background:rgba(74,144,255,.07);color:#6EB5FF;border:1px solid rgba(74,144,255,.16)}
button{
  -webkit-tap-highlight-color:transparent;
  position:relative;overflow:hidden;
  transition:transform .12s cubic-bezier(.4,0,.6,1),
             box-shadow .15s cubic-bezier(.4,0,.6,1),
             filter .08s,opacity .12s,background .18s
}
button:active{filter:brightness(1.22)}
.tab,.du-nav-btn,.rbtn,.ac-toggle,.ac-vt,.du-ag-item,.day-hdr,.csv-day-chip,.call-card,.du-card,.ver-mas-btn{position:relative;overflow:hidden}
img.emoji{height:1.1em;width:1.1em;vertical-align:-0.15em;display:inline-block;pointer-events:none}
/* ── Badge repeticiones de número ── */
.cc-num-wrap{display:flex;align-items:center;gap:7px;min-width:0;flex:1}
.num-cnt{font-size:10px;font-weight:700;color:#A060F0;background:rgba(144,64,240,.13);border:1px solid rgba(144,64,240,.22);border-radius:7px;padding:2px 7px;white-space:nowrap;flex-shrink:0}
/* ── Trigger "X veces llamado" ── */
.cc-hist-trigger{display:flex;align-items:center;gap:10px;background:rgba(144,64,240,.07);border:1.5px solid rgba(144,64,240,.2);border-radius:11px;padding:9px 13px;cursor:pointer;width:100%;margin:4px 0 6px;transition:.15s;-webkit-tap-highlight-color:transparent;box-sizing:border-box;text-align:left}
.cc-hist-trigger:active{background:rgba(144,64,240,.16);transform:scale(.985)}
.cc-hist-trigger.open{background:rgba(144,64,240,.13);border-color:rgba(144,64,240,.38)}
.cht-count{font-size:17px;font-weight:900;color:#D0A8FF;line-height:1;letter-spacing:-.5px;flex-shrink:0}
.cht-label{font-size:12px;font-weight:700;color:rgba(200,170,255,.65);flex:1;letter-spacing:.02em;text-transform:uppercase}
.cht-arrow{color:rgba(190,160,255,.38);font-size:10px;flex-shrink:0;transition:transform .25s;line-height:1}
.cc-hist-trigger.open .cht-arrow{transform:rotate(180deg)}
/* ── Panel historial (expandible) ── */
.cc-hist-panel{margin:0 0 8px;border-radius:11px;overflow:hidden;border:1px solid rgba(144,64,240,.18);background:rgba(8,3,22,.65)}
.cc-hist-day-block+.cc-hist-day-block{border-top:1px solid rgba(144,64,240,.1)}
.cc-hist-day-hdr{display:flex;align-items:center;gap:8px;padding:7px 12px 5px;background:rgba(144,64,240,.07)}
.cc-hist-day-name{font-size:11px;font-weight:800;color:#C090FF;text-transform:uppercase;letter-spacing:.06em}
.cc-hist-day-sub{font-size:10px;color:rgba(190,160,255,.35);margin-left:auto}
.cc-hist-call{display:flex;align-items:center;gap:9px;padding:6px 12px}
.cc-hist-call+.cc-hist-call{border-top:1px solid rgba(255,255,255,.025)}
.cc-hist-call-dot{width:6px;height:6px;border-radius:50%;flex-shrink:0;background:rgba(160,130,200,.22)}
.cc-hist-call-dot.ok{background:#22D890;box-shadow:0 0 5px rgba(34,216,144,.4)}
.cc-hist-call-time{font-size:12px;font-weight:700;color:#D0B8FF;font-variant-numeric:tabular-nums}
.cc-hist-call-dur{font-size:11px;font-weight:600;color:#22D890;margin-left:4px}
.gc-chips{display:flex;flex-wrap:wrap;gap:6px;margin:8px 0 9px}
.gc-chip{display:inline-flex;align-items:center;gap:7px;background:rgba(255,255,255,.05);border:1px solid rgba(144,64,240,.2);border-radius:20px;padding:4px 10px 4px 8px;transition:.15s}
.gc-chip.gc-editing{background:rgba(144,64,240,.12);border-color:rgba(144,64,240,.5)}
.gc-time{font-size:12px;color:#D0C0FF;font-weight:700;font-variant-numeric:tabular-nums;letter-spacing:.03em}
.gc-time::before{content:"🕐";font-size:11px;margin-right:2px}
.gc-dur{font-size:11px;font-weight:600}
.gc-ok{color:#22D890}
.gc-miss{color:#7050A8;font-weight:500}
.gc-edit-btn{background:none;border:none;cursor:pointer;color:rgba(160,96,240,.45);font-size:11px;padding:0;line-height:1;transition:.15s;flex-shrink:0;-webkit-tap-highlight-color:transparent}
.gc-edit-btn:active{color:#C080FF;transform:scale(1.2)}
.gc-dur-inp{width:52px;background:rgba(144,64,240,.15);border:none;border-bottom:1.5px solid #A060F0;color:#EEE8FF;font-size:11px;font-weight:700;padding:2px 4px;border-radius:3px 3px 0 0;outline:none;font-family:inherit;text-align:center}
.gc-sv-dur{background:none;border:none;cursor:pointer;color:#22D890;font-size:14px;font-weight:900;padding:0 1px;line-height:1;-webkit-tap-highlight-color:transparent}
.gc-cn-dur{background:none;border:none;cursor:pointer;color:rgba(255,255,255,.35);font-size:13px;padding:0 1px;line-height:1;-webkit-tap-highlight-color:transparent}
"""

def login_page(error=""):
    err = f'<div class="err">{error}</div>' if error else ""
    return f"""<!DOCTYPE html><html lang="es"><head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>AutoCall — Admin</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml;base64,PHN2ZyB2aWV3Qm94PSIwIDAgMzIgMzIiIHhtbG5zPSJodHRwOi8vd3d3LnczLm9yZy8yMDAwL3N2ZyI+CiAgPGRlZnM+CiAgICA8bGluZWFyR3JhZGllbnQgaWQ9ImJnIiB4MT0iMCIgeTE9IjAiIHgyPSIxIiB5Mj0iMSI+CiAgICAgIDxzdG9wIG9mZnNldD0iMCUiIHN0b3AtY29sb3I9IiMyQzBFOTAiLz4KICAgICAgPHN0b3Agb2Zmc2V0PSIxMDAlIiBzdG9wLWNvbG9yPSIjMDkwMzFFIi8+CiAgICA8L2xpbmVhckdyYWRpZW50PgogICAgPGxpbmVhckdyYWRpZW50IGlkPSJpY28iIHgxPSIwIiB5MT0iMCIgeDI9IjAuNyIgeTI9IjEiPgogICAgICA8c3RvcCBvZmZzZXQ9IjAlIiBzdG9wLWNvbG9yPSIjRUFCMEZGIi8+CiAgICAgIDxzdG9wIG9mZnNldD0iMTAwJSIgc3RvcC1jb2xvcj0iIzkwNDBFOCIvPgogICAgPC9saW5lYXJHcmFkaWVudD4KICAgIDxsaW5lYXJHcmFkaWVudCBpZD0ic2lnIiB4MT0iMCIgeTE9IjAiIHgyPSIxIiB5Mj0iMSI+CiAgICAgIDxzdG9wIG9mZnNldD0iMCUiIHN0b3AtY29sb3I9IiNEMDgwRkYiLz4KICAgICAgPHN0b3Agb2Zmc2V0PSIxMDAlIiBzdG9wLWNvbG9yPSIjNzAyMEMwIi8+CiAgICA8L2xpbmVhckdyYWRpZW50PgogICAgPGZpbHRlciBpZD0iZ2xvdyIgeD0iLTMwJSIgeT0iLTMwJSIgd2lkdGg9IjE2MCUiIGhlaWdodD0iMTYwJSI+CiAgICAgIDxmZUdhdXNzaWFuQmx1ciBzdGREZXZpYXRpb249IjEuMiIgcmVzdWx0PSJibHVyIi8+CiAgICAgIDxmZU1lcmdlPjxmZU1lcmdlTm9kZSBpbj0iYmx1ciIvPjxmZU1lcmdlTm9kZSBpbj0iU291cmNlR3JhcGhpYyIvPjwvZmVNZXJnZT4KICAgIDwvZmlsdGVyPgogIDwvZGVmcz4KCiAgPHJlY3Qgd2lkdGg9IjMyIiBoZWlnaHQ9IjMyIiByeD0iOCIgZmlsbD0idXJsKCNiZykiLz4KICA8cmVjdCB4PSIxIiB5PSIxIiB3aWR0aD0iMzAiIGhlaWdodD0iMzAiIHJ4PSI3LjIiIGZpbGw9Im5vbmUiCiAgICAgICAgc3Ryb2tlPSIjNjgyMEMwIiBzdHJva2Utd2lkdGg9IjEiIG9wYWNpdHk9IjAuNTUiLz4KCiAgPHBhdGggZmlsdGVyPSJ1cmwoI2dsb3cpIiBmaWxsPSJ1cmwoI2ljbykiCiAgICBkPSJNOS41IDEyLjIgQzkuMiAxMC44IDEwLjMgOSAxMS44IDguNCBMMTMuNiA3LjggTDE1LjggMTIuNiBMMTMuNiAxNC4xCiAgICAgICBDMTQuNiAxNi4xIDE2LjIgMTcuNyAxOC4yIDE4LjYgTDE5LjggMTYuNiBMMjQuNCAxOC42IEwyMy44IDIwLjYKICAgICAgIEMyMy4yIDIyLjIgMjEuMSAyMy4xIDE5LjQgMjIuNCBDMTMuMiAyMC4wIDkuMCAxNi4wIDkuNSAxMi4yIFoiLz4KCiAgPHBhdGggZmlsbD0ibm9uZSIgc3Ryb2tlPSJ1cmwoI3NpZykiIHN0cm9rZS13aWR0aD0iMi4yIgogICAgICAgIHN0cm9rZS1saW5lY2FwPSJyb3VuZCIgb3BhY2l0eT0iMC45IgogICAgICAgIGQ9Ik0gMjAuNSAxMCBBIDUgNSAwIDAgMSAyNC42IDE0LjQiLz4KCiAgPHBhdGggZmlsbD0ibm9uZSIgc3Ryb2tlPSJ1cmwoI3NpZykiIHN0cm9rZS13aWR0aD0iMS42IgogICAgICAgIHN0cm9rZS1saW5lY2FwPSJyb3VuZCIgb3BhY2l0eT0iMC41IgogICAgICAgIGQ9Ik0gMjIgNyBBIDguNSA4LjUgMCAwIDEgMjggMTQiLz4KCiAgPGNpcmNsZSBjeD0iMjAuNSIgY3k9IjEwIiByPSIxLjQiIGZpbGw9IiNFMEEwRkYiIG9wYWNpdHk9IjAuOSIvPgo8L3N2Zz4K"/>
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
:root{{--bg:#06061A;--brd:rgba(144,64,240,.18);--p:#9040F0;--p2:#B060FF;--txt:#EEE8FF;--sub:#8070A8}}
html,body{{height:100%;overflow-x:hidden}}
body{{background:var(--bg);color:var(--txt);
  font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;
  display:flex;align-items:center;justify-content:center;
  min-height:100vh;-webkit-font-smoothing:antialiased}}
.aurora{{position:fixed;inset:0;overflow:hidden;pointer-events:none;z-index:0}}
.blob{{position:absolute;border-radius:50%;filter:blur(80px);opacity:.35}}
.blob1{{width:600px;height:600px;background:radial-gradient(circle,#6020D0,transparent 70%);
        top:-200px;left:-150px;animation:blob1 12s ease-in-out infinite}}
.blob2{{width:500px;height:500px;background:radial-gradient(circle,#3010A0,transparent 70%);
        bottom:-150px;right:-100px;animation:blob2 15s ease-in-out infinite}}
.blob3{{width:400px;height:400px;background:radial-gradient(circle,#8030E0,transparent 70%);
        top:50%;left:50%;transform:translate(-50%,-50%);animation:blob3 10s ease-in-out infinite}}
@keyframes blob1{{0%,100%{{transform:translate(0,0) scale(1)}}50%{{transform:translate(60px,-40px) scale(1.1)}}}}
@keyframes blob2{{0%,100%{{transform:translate(0,0) scale(1)}}50%{{transform:translate(-50px,30px) scale(0.9)}}}}
@keyframes blob3{{0%,100%{{transform:translate(-50%,-50%) scale(1)}}50%{{transform:translate(-50%,-50%) scale(1.15)}}}}
#particles{{position:fixed;inset:0;pointer-events:none;z-index:1}}
.box{{position:relative;z-index:10;
  background:linear-gradient(160deg,rgba(14,8,40,.95) 0%,rgba(10,6,32,.98) 100%);
  border:1px solid rgba(144,64,240,.35);border-radius:24px;
  padding:44px 36px 36px;text-align:center;max-width:360px;width:92%;
  box-shadow:0 24px 80px rgba(0,0,0,.8),
             0 0 0 1px rgba(144,64,240,.12),
             0 0 40px rgba(144,64,240,.12),
             inset 0 1px 0 rgba(255,255,255,.06);
  animation:cardIn .7s cubic-bezier(.22,1,.36,1) both}}
@keyframes cardIn{{
  from{{opacity:0;transform:translateY(28px);filter:blur(8px)}}
  to{{opacity:1;transform:translateY(0);filter:blur(0)}}}}
.ico-wrap{{position:relative;display:inline-block;margin-bottom:16px}}
.ico{{font-size:44px;position:relative;z-index:2;
      filter:drop-shadow(0 0 16px rgba(144,64,240,.6));
      animation:iconFloat 3s ease-in-out infinite}}
@keyframes iconFloat{{0%,100%{{transform:translateY(0)}}50%{{transform:translateY(-5px)}}}}
.ping{{position:absolute;top:50%;left:50%;width:60px;height:60px;border-radius:50%;
       transform:translate(-50%,-50%);background:rgba(144,64,240,.25);
       animation:ping 2s cubic-bezier(0,0,.2,1) infinite}}
@keyframes ping{{
  0%{{transform:translate(-50%,-50%) scale(.8);opacity:.8}}
  100%{{transform:translate(-50%,-50%) scale(2.5);opacity:0}}}}
h2{{font-size:26px;font-weight:800;margin-bottom:4px;
    background:linear-gradient(90deg,#D090FF 0%,#8040E0 100%);
    -webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text;
    animation:cardIn .7s .1s cubic-bezier(.22,1,.36,1) both}}
.sub{{color:var(--sub);font-size:13px;margin-bottom:32px;
      animation:cardIn .7s .15s cubic-bezier(.22,1,.36,1) both}}
.field{{position:relative;margin-bottom:20px;text-align:left;
        animation:cardIn .7s calc(.2s + var(--i)*.08s) cubic-bezier(.22,1,.36,1) both}}
.field:nth-child(1){{--i:0}}.field:nth-child(2){{--i:1}}
.field input{{width:100%;background:rgba(255,255,255,.04);
  border:1px solid rgba(144,64,240,.25);border-radius:14px;
  color:var(--txt);font-size:15px;padding:22px 16px 8px;outline:none;
  transition:border-color .25s,box-shadow .25s,background .25s;font-family:inherit}}
.field label{{position:absolute;left:16px;top:50%;transform:translateY(-50%);
  font-size:14px;color:rgba(160,140,200,.7);pointer-events:none;
  transition:all .2s cubic-bezier(.4,0,.2,1)}}
.field input:focus+label,.field input:not(:placeholder-shown)+label{{
  top:12px;transform:translateY(0);font-size:10px;color:var(--p2);
  letter-spacing:.1em;text-transform:uppercase;font-weight:700}}
.field input:focus{{border-color:var(--p);background:rgba(144,64,240,.06);
  box-shadow:0 0 0 3px rgba(144,64,240,.18),0 0 24px rgba(144,64,240,.1)}}
.btn-wrap{{animation:cardIn .7s .4s cubic-bezier(.22,1,.36,1) both}}
button{{position:relative;overflow:hidden;width:100%;
  background:linear-gradient(135deg,#5020A8 0%,#9030E8 50%,#A040FF 100%);
  border:none;border-radius:14px;color:#fff;font-size:15px;font-weight:700;
  padding:15px;cursor:pointer;margin-top:4px;
  box-shadow:0 4px 24px rgba(144,64,240,.35);
  transition:box-shadow .25s,transform .15s;font-family:inherit}}
button::before{{content:'';position:absolute;top:0;left:-100%;width:60%;height:100%;
  background:linear-gradient(90deg,transparent,rgba(255,255,255,.2),transparent);
  animation:shimmer 3s ease-in-out 1s infinite}}
@keyframes shimmer{{0%{{left:-100%}}100%{{left:200%}}}}
button:hover{{box-shadow:0 8px 36px rgba(144,64,240,.55);transform:translateY(-2px)}}
button:active{{transform:translateY(0)}}
button:disabled{{opacity:.7;cursor:not-allowed;transform:none}}
.ripple{{position:absolute;border-radius:50%;background:rgba(255,255,255,.3);
  transform:scale(0);animation:ripple .6s linear;pointer-events:none}}
@keyframes ripple{{to{{transform:scale(4);opacity:0}}}}
.spin{{display:inline-block;width:18px;height:18px;
  border:2px solid rgba(255,255,255,.4);border-top-color:#fff;border-radius:50%;
  animation:spin .7s linear infinite;vertical-align:middle}}
@keyframes spin{{to{{transform:rotate(360deg)}}}}
.err{{color:#FF6060;font-size:13px;margin-bottom:20px;
  background:rgba(255,80,80,.07);border:1px solid rgba(255,80,80,.2);
  border-radius:12px;padding:12px;animation:errIn .4s ease both}}
@keyframes errIn{{from{{opacity:0;transform:translateY(-8px)}}to{{opacity:1;transform:translateY(0)}}}}
.shake{{animation:shake .5s cubic-bezier(.36,.07,.19,.97) both!important}}
@keyframes shake{{
  10%,90%{{transform:translateX(-2px)}}
  20%,80%{{transform:translateX(4px)}}
  30%,50%,70%{{transform:translateX(-6px)}}
  40%,60%{{transform:translateX(6px)}}}}
.line{{display:flex;align-items:center;gap:10px;margin:24px 0 0;
  color:rgba(144,64,240,.3);font-size:11px;
  animation:cardIn .7s .45s cubic-bezier(.22,1,.36,1) both}}
.line::before,.line::after{{content:'';flex:1;height:1px;background:var(--brd)}}

/* ── Autofill — mantener fondo oscuro ── */
.field input:-webkit-autofill,
.field input:-webkit-autofill:hover,
.field input:-webkit-autofill:focus {{
  -webkit-box-shadow:0 0 0 1000px rgba(10,6,32,.98) inset,
                     0 0 0 3px rgba(144,64,240,.18);
  -webkit-text-fill-color:#EEE8FF;
  caret-color:#EEE8FF;
  transition:background-color 9999s ease-in-out 0s;
}}

/* ── Typing sparks ── */
@keyframes kspFloat{{
  0%{{transform:translate(0,0) scale(1);opacity:1}}
  100%{{transform:translate(var(--kx),var(--ky)) scale(0);opacity:0}}
}}
.ksp{{position:fixed;border-radius:50%;pointer-events:none;z-index:9999;
  background:radial-gradient(circle,#F0C0FF 0%,#A040FF 55%,transparent 100%);
  box-shadow:0 0 6px 2px rgba(176,96,255,.5)}}

/* ── Input pulse per keystroke ── */
@keyframes inpPulse{{
  0%{{box-shadow:0 0 0 3px rgba(144,64,240,.18),0 0 28px rgba(176,96,255,.5)}}
  100%{{box-shadow:0 0 0 3px rgba(144,64,240,.18),0 0 24px rgba(144,64,240,.1)}}
}}
.field input.kpulse{{
  border-color:#C080FF !important;
  animation:inpPulse .35s ease-out forwards !important;
}}
</style></head><body>
<div class="aurora">
  <div class="blob blob1"></div>
  <div class="blob blob2"></div>
  <div class="blob blob3"></div>
</div>
<canvas id="particles"></canvas>
<div class="box" id="box">
  <div class="ico-wrap">
    <div class="ping"></div>
    <div class="ico">&#128225;</div>
  </div>
  <h2>AutoCall</h2>
  <p class="sub">Panel privado de administraci&#243;n</p>
  {err}
  <form method="post" action="/admin-login" id="loginForm">
    <div class="field">
      <input type="text" name="username" id="u" placeholder=" " autocomplete="username" autofocus>
      <label for="u">Usuario</label>
    </div>
    <div class="field">
      <input type="password" name="password" id="p" placeholder=" " autocomplete="current-password">
      <label for="p">Contrase&#241;a</label>
    </div>
    <div class="btn-wrap">
      <button type="submit" id="btn">Entrar &#8594;</button>
    </div>
  </form>
  <div class="line">AutoCall &copy; 2026</div>
</div>
<script>
(function(){{
  const c=document.getElementById('particles'),ctx=c.getContext('2d');
  let W,H,pts=[];
  function resize(){{W=c.width=innerWidth;H=c.height=innerHeight;}}
  resize();window.addEventListener('resize',resize);
  for(let i=0;i<40;i++)pts.push({{
    x:Math.random()*W,y:Math.random()*H,
    r:Math.random()*1.5+.5,
    vx:(Math.random()-.5)*.3,vy:-(Math.random()*.4+.1),
    o:Math.random()*.3+.08
  }});
  function draw(){{
    ctx.clearRect(0,0,W,H);
    pts.forEach(p=>{{
      ctx.beginPath();ctx.arc(p.x,p.y,p.r,0,Math.PI*2);
      ctx.fillStyle=`rgba(176,96,255,${{p.o}})`;ctx.fill();
      p.x+=p.vx;p.y+=p.vy;
      if(p.y<-10){{p.y=H+10;p.x=Math.random()*W;}}
      if(p.x<-10)p.x=W+10;if(p.x>W+10)p.x=-10;
    }});
    requestAnimationFrame(draw);
  }}
  draw();
}})();
document.getElementById('btn').addEventListener('click',function(e){{
  const r=document.createElement('span');r.className='ripple';
  const rect=this.getBoundingClientRect(),s=Math.max(rect.width,rect.height);
  r.style.cssText=`width:${{s}}px;height:${{s}}px;left:${{e.clientX-rect.left-s/2}}px;top:${{e.clientY-rect.top-s/2}}px`;
  this.appendChild(r);setTimeout(()=>r.remove(),600);
}});
document.getElementById('loginForm').addEventListener('submit',function(){{
  const b=document.getElementById('btn');b.disabled=true;
  b.innerHTML='<span class="spin"></span>';
}});
{"document.getElementById('box').classList.add('shake');" if error else ""}

/* ── Typing effect: sparks + border pulse ── */
(function(){{
  function spawnSparks(inp){{
    var rect=inp.getBoundingClientRect();
    var n=Math.floor(Math.random()*3)+2;
    for(var i=0;i<n;i++){{
      var s=document.createElement('span');
      s.className='ksp';
      var size=Math.random()*5+2;
      var x=rect.left+Math.random()*rect.width;
      var y=rect.top+rect.height*.6;
      var dx=(Math.random()-.5)*70;
      var dy=-(Math.random()*55+25);
      var dur=(Math.random()*.35+.45).toFixed(2);
      s.style.cssText='width:'+size+'px;height:'+size+'px;'
        +'left:'+x+'px;top:'+y+'px;'
        +'--kx:'+dx+'px;--ky:'+dy+'px;'
        +'animation:kspFloat '+dur+'s cubic-bezier(.4,.8,.6,1) forwards;';
      document.body.appendChild(s);
      setTimeout(function(el){{el.remove();}},700,s);
    }}
  }}
  ['u','p'].forEach(function(id){{
    var inp=document.getElementById(id);
    if(!inp)return;
    inp.addEventListener('input',function(){{
      spawnSparks(inp);
      inp.classList.remove('kpulse');
      void inp.offsetWidth;
      inp.classList.add('kpulse');
      clearTimeout(inp._kt);
      inp._kt=setTimeout(function(){{inp.classList.remove('kpulse');}},350);
    }});
  }});
}})();
</script>
</body></html>"""

# ── Panel principal ────────────────────────────────────────────────────────────

@app.get("/admin-panel", response_class=HTMLResponse)
def admin_panel(request: Request, tab: str = "historial"):
    if not is_auth(request):
        return HTMLResponse(login_page())

    with db() as c:
        calls   = c.execute("SELECT id,ts,number,code,duration,note FROM calls ORDER BY id DESC").fetchall()
        devices = c.execute("SELECT code,name FROM devices ORDER BY code").fetchall()
        total   = c.execute("SELECT COUNT(*) FROM calls").fetchone()[0]
        dev_counts_rows = c.execute(
            "SELECT code, COUNT(*) AS cnt FROM calls GROUP BY code"
        ).fetchall()
        dev_last_rows = c.execute(
            "SELECT code, ts AS last_ts FROM calls WHERE id IN (SELECT MAX(id) FROM calls GROUP BY code)"
        ).fetchall()
    dev_map    = {r["code"]: r["name"] for r in devices}
    dev_counts = {r["code"]: r["cnt"] for r in dev_counts_rows}
    dev_last   = {r["code"]: r["last_ts"] for r in dev_last_rows}

    # ── Pestaña historial — agrupado por día ─────────────────────────────────
    _now_h    = datetime.now(SPAIN_TZ).replace(tzinfo=None)
    _hoy_pfx  = _now_h.strftime("%Y-%m-%d")
    _ayer_pfx = (_now_h - timedelta(days=1)).strftime("%Y-%m-%d")
    _meses    = ["","ENE","FEB","MAR","ABR","MAY","JUN","JUL","AGO","SEP","OCT","NOV","DIC"]
    _dias_es  = ["Lunes","Martes","Miércoles","Jueves","Viernes","Sábado","Domingo"]

    # Agrupar llamadas por YYYY-MM-DD
    _days_map: dict = defaultdict(list)
    for r in calls:
        dk = r["ts"][:10] if r["ts"] else "0000-00-00"
        _days_map[dk].append(r)

    # Ordenar días descendente (ISO sort is lexicographic = chronological)
    def _day_sort_key(s):
        return s
    _sorted_days = sorted(_days_map.items(), key=lambda x: _day_sort_key(x[0]), reverse=True)

    def _build_cc(cr, dev_map_ref, show_time_only=True):
        dev  = dev_map_ref.get(cr["code"], "") or cr["code"] or ""
        dur  = cr["duration"] or ""
        note = (cr["note"] or "").replace('"', '&quot;')
        rid  = cr["id"]
        ts   = cr["ts"] or ""
        # Convertir ISO a formato display dd/mm/yyyy HH:MM:SS
        _tsd = (ts[8:10]+'/'+ts[5:7]+'/'+ts[:4]+ts[10:]) if (len(ts)>=10 and ts[4:5]=='-') else ts
        time_str = _tsd[11:] if (show_time_only and len(_tsd) > 11) else _tsd
        dur_badge  = f'<span class="dur-ok">&#9201;&nbsp;{dur}</span>' if dur and dur != "0:00" else ''
        dev_badge  = f'<span class="dev-badge">{dev}</span>' if dev else ''
        return (
            f'<div class="cc" id="card-{rid}">'
            f'<div class="cc-row1"><span class="num">{cr["number"]}</span>{dur_badge}</div>'
            f'<div class="cc-row2"><span class="cc-time">{time_str}</span>{dev_badge}</div>'
            f'<div class="cc-note-row">'
            f'<input class="note-inp" id="note-{rid}" value="{note}"'
            f' placeholder="A&#241;ade una nota..." oninput="dirty.add(this.id)"'
            f' onkeydown="if(event.keyCode===13){{event.preventDefault();sf(this.id.slice(5),this.nextElementSibling)}}">'
            f'<button class="sv-btn" onclick="sf({rid},this)">Guardar</button>'
            f'</div></div>'
        )

    _meses_full = ["","Enero","Febrero","Marzo","Abril","Mayo","Junio","Julio",
                   "Agosto","Septiembre","Octubre","Noviembre","Diciembre"]
    # _hoy_pfx is now ISO yyyy-mm-dd; derive current month key as MM/YYYY
    _today_iso_parts = _hoy_pfx.split("-")  # ["yyyy","mm","dd"]
    _cur_month_key = f"{_today_iso_parts[1]}/{_today_iso_parts[0]}" if len(_today_iso_parts) == 3 else "00/0000"  # MM/YYYY

    def _build_day_html(day_str, day_calls):
        grp_cls = "g-today" if day_str == _hoy_pfx else ("g-ayer" if day_str == _ayer_pfx else "")
        # day_str is ISO yyyy-mm-dd
        parts   = day_str.split("-")
        year_str = parts[0] if len(parts)==3 else "????"
        mon_int  = int(parts[1]) if (len(parts)==3 and parts[1].isdigit()) else 0
        day_num  = parts[2] if len(parts)==3 else "??"
        mon_abbr = _meses[mon_int] if 0 < mon_int <= 12 else "???"
        try:
            from datetime import date as _dt_date
            _d = _dt_date(int(year_str), mon_int, int(day_num))
            weekday_name = _dias_es[_d.weekday()]
        except Exception:
            weekday_name = ""
        total = len(day_calls)
        label_html = ""
        if grp_cls == "g-today":
            label_html = '<span class="dh-label">HOY</span>'
        elif grp_cls == "g-ayer":
            label_html = '<span class="dh-label">AYER</span>'
        shown  = day_calls if grp_cls == "g-today" else day_calls[:5]
        hidden = total - len(shown)
        calls_html = "".join(_build_cc(c, dev_map) for c in shown)
        if hidden > 0:
            calls_html += (
                f'<button class="ver-mas-btn" data-s="{day_str}" onclick="loadMore(this)">'
                f'&#8595;&nbsp;&nbsp;Ver {hidden} llamadas m&#225;s</button>'
            )
        return (
            f'<div class="day-group {grp_cls}" data-day="{day_str}">'
            f'<div class="day-hdr" onclick="toggleDay(this)">'
            f'<div class="dh-date-block"><div class="dh-day-num">{day_num}</div>'
            f'<div class="dh-month">{mon_abbr}</div><div class="dh-year">{year_str}</div></div>'
            f'<div class="dh-info">'
            f'<div class="dh-label-row">{label_html}<span class="dh-weekday">{weekday_name}</span></div>'
            f'<div class="dh-stats">'
            f'<span class="dh-stat"><span class="dh-dot dot-calls"></span><b>{total}</b> llamadas</span>'
            f'</div></div>'
            f'<div class="dh-right">'
            f'<div class="dh-count-big">{total}</div>'
            f'<div class="dh-count-lbl">{"llamada" if total==1 else "llamadas"}</div>'
            f'<div class="dh-chevron">&#8964;</div>'
            f'</div></div>'
            f'<div class="day-calls">{calls_html}</div>'
            f'</div>'
        )

    # Agrupar días por mes (MM/YYYY) — day_str is ISO yyyy-mm-dd
    _months_map: dict = {}
    _months_order = []
    for day_str, day_calls in _sorted_days:
        p = day_str.split("-")
        mk = f"{p[1]}/{p[0]}" if len(p)==3 else "00/0000"  # MM/YYYY
        if mk not in _months_map:
            _months_map[mk] = []
            _months_order.append(mk)
        _months_map[mk].append((day_str, day_calls))

    filas = ""
    for mk in _months_order:
        mk_parts   = mk.split("/")
        mon_int    = int(mk_parts[0]) if mk_parts[0].isdigit() else 0
        year_int   = int(mk_parts[1]) if len(mk_parts)>1 and mk_parts[1].isdigit() else 0
        month_name = _meses_full[mon_int] if 0 < mon_int <= 12 else "???"
        month_total = sum(len(dc) for _, dc in _months_map[mk])
        m_open = " open" if mk == _cur_month_key else ""
        days_html = "".join(_build_day_html(ds, dc) for ds, dc in _months_map[mk])
        filas += (
            f'<div class="month-group{m_open}" data-month="{mk}">'
            f'<div class="month-hdr" onclick="toggleMonth(this)">'
            f'<div class="mh-left">'
            f'<div class="mh-info">'
            f'<div class="mh-name">{month_name}</div>'
            f'<div class="mh-year">{year_int}</div>'
            f'</div></div>'
            f'<div class="mh-right">'
            f'<div class="mh-stats"><div class="mh-cnt">{month_total}</div>'
            f'<div class="mh-cnt-lbl">llamadas</div></div>'
            f'<div class="mh-chv">&#8964;</div>'
            f'</div></div>'
            f'<div class="month-days">{days_html}</div>'
            f'</div>'
        )
    if not filas:
        filas = '<div class="call-empty">Sin llamadas registradas todav&#237;a</div>'

    # ── Pestaña dispositivos ───────────────────────────────────────────────────
    def _dev_status_badge(last_ts):
        if not last_ts:
            return "dv-st-new", "Sin llamadas"
        try:
            dt    = _parse_ts(last_ts)
            hours = (_now_h - dt).total_seconds() / 3600
            if hours < 24:
                return "dv-st-activo", "Activo"
            elif hours < 168:
                return "dv-st-dormido", "Dormido"
            else:
                return "dv-st-inactivo", "Inactivo"
        except Exception:
            return "dv-st-new", "Sin datos"

    def _dev_ago(last_ts):
        if not last_ts:
            return ""
        try:
            dt  = _parse_ts(last_ts)
            sec = (_now_h - dt).total_seconds()
            if sec < 60:   return "ahora"
            if sec < 3600: return f"hace {int(sec//60)}m"
            if sec < 86400: return f"hace {int(sec//3600)}h"
            return f"hace {int(sec//86400)}d"
        except Exception:
            return ""

    dev_rows = ""
    for d in devices:
        code      = d["code"]
        name      = d["name"] or ""
        cnt       = dev_counts.get(code, 0)
        last_ts   = dev_last.get(code)
        st_cls, st_lbl = _dev_status_badge(last_ts)
        ago       = _dev_ago(last_ts)
        cnt_lbl   = f"{cnt} llamada{'s' if cnt != 1 else ''}"
        name_safe = name.replace('"', '&quot;')
        dev_rows += (
            f'<div class="dv-card" id="devrow-{code}">'
            f'<div class="dv-card-top">'
            f'<div class="dv-avatar">&#128241;</div>'
            f'<div class="dv-info">'
            f'<div class="dv-code-row">'
            f'<span class="dv-code">{code}</span>'
            f'<span class="dv-status {st_cls}">{st_lbl}</span>'
            f'</div>'
            f'<div class="dv-name-txt">{name or "Sin nombre"}</div>'
            f'</div>'
            f'<div class="dv-btns">'
            f'<button class="dv-btn dv-btn-qr" onclick="showDeviceQR(\'{code}\')" title="QR"><span class="dv-btn-ico">&#128247;</span>QR</button>'
            f'<button class="dv-btn dv-btn-edit" onclick="toggleDevEdit(\'{code}\')" title="Editar"><span class="dv-btn-ico">&#9998;</span>Editar</button>'
            f'<button class="dv-btn dv-btn-del" data-code="{code}" onclick="deleteDevice(\'{code}\',this)"><span class="dv-btn-ico">&#128465;</span>Borrar</button>'
            f'</div>'
            f'</div>'
            f'<div class="dv-stats-row">'
            f'<span class="dv-stat-calls">&#128222; {cnt_lbl}</span>'
            f'<span class="dv-stat-last" data-ts="{last_ts or ""}">{ago}</span>'
            f'</div>'
            f'<div class="dv-edit-form" id="dvedit_{code}">'
            f'<div class="dv-edit-row">'
            f'<span class="dv-edit-lbl">C&#243;digo</span>'
            f'<div class="dv-edit-inp-wrap">'
            f'<input class="ei" id="dc_{code}" value="{code}"'
            f' style="font-family:monospace;letter-spacing:2px;text-transform:uppercase;color:#A060FF;flex:1;min-width:0"'
            f' oninput="this.value=this.value.toUpperCase()">'
            f'<button class="sv" onclick="renameCode(\'{code}\',this)">Guardar</button>'
            f'</div></div>'
            f'<div class="dv-edit-row">'
            f'<span class="dv-edit-lbl">Nombre</span>'
            f'<div class="dv-edit-inp-wrap">'
            f'<input class="ei" id="dn_{code}" value="{name_safe}" placeholder="Nombre del dispositivo" style="flex:1;min-width:0">'
            f'<button class="sv" onclick="saveName(\'{code}\',this)">Guardar</button>'
            f'</div></div>'
            f'</div>'
            f'</div>'
        )
    if not dev_rows:
        dev_rows = '<div class="dv-empty"><div class="dv-empty-ico">&#128241;</div><div class="dv-empty-txt">Sin dispositivos. Pulsa + Nuevo para crear el primero.</div></div>'

    # ── Stats para la gráfica — queries directas, independientes del LIMIT 500 ──
    now_sp      = datetime.now(SPAIN_TZ).replace(tzinfo=None)
    today_dt    = now_sp.replace(hour=0, minute=0, second=0, microsecond=0)
    week_cutoff   = today_dt - timedelta(days=6)
    yesterday_dt  = today_dt - timedelta(days=1)
    today_prefix  = today_dt.strftime("%Y-%m-%d")
    yest_prefix   = yesterday_dt.strftime("%Y-%m-%d")
    with db() as c:
        g_today = c.execute(
            "SELECT COUNT(*) FROM calls WHERE ts LIKE ?", (today_prefix + "%",)
        ).fetchone()[0]
        g_yesterday = c.execute(
            "SELECT COUNT(*) FROM calls WHERE ts LIKE ?", (yest_prefix + "%",)
        ).fetchone()[0]
        all_days = c.execute("SELECT substr(ts,1,10) AS day FROM calls").fetchall()
    day_counts: dict = defaultdict(int)
    g_week = 0
    for r in all_days:
        try:
            dt = datetime.strptime(r["day"], "%Y-%m-%d")
            day_counts[dt] += 1
            if dt >= week_cutoff:
                g_week += 1
        except Exception:
            pass
    chart_labels = [(week_cutoff + timedelta(days=i)).strftime("%d/%m") for i in [0,1,2,3,4,5,6]]
    chart_data   = [day_counts.get(week_cutoff + timedelta(days=i), 0) for i in [0,1,2,3,4,5,6]]

    # Tabla completa de llamadas por día (todos los días con datos, orden descendente)
    _DAYS_ES = ["Lun","Mar","Mié","Jue","Vie","Sáb","Dom"]
    all_days_sorted = sorted(day_counts.items(), key=lambda x: x[0], reverse=True)
    max_day = max(day_counts.values()) if day_counts else 1
    table_rows = ""
    for dt, cnt in all_days_sorted:
        pct  = round(cnt / max_day * 100, 1)
        pct_int = int(pct)
        dstr = dt.strftime("%d/%m/%Y")
        wday = _DAYS_ES[dt.weekday()]
        if dt == today_dt:
            badge = '<span class="dt-badge dt-b-hoy">HOY</span>'
            rcls  = "dt-today"
        elif dt == yesterday_dt:
            badge = '<span class="dt-badge dt-b-ayer">AYER</span>'
            rcls  = "dt-ayer"
        else:
            badge = ""
            rcls  = ""
        table_rows += (
            f'<tr class="{rcls}">'
            f'<td class="dt-date">{dstr}<span class="dt-weekday">{wday}</span>{badge}</td>'
            f'<td class="dt-num">{cnt}</td>'
            f'<td class="dt-bar-cell"><div class="dt-bar" style="width:{pct_int}%"></div>'
            f'<span class="dt-pct">{pct}%</span></td>'
            f'</tr>'
        )

    h_on  = "on" if tab == "historial"    else ""
    d_on  = "on" if tab == "dispositivos" else ""
    g_on  = "on" if tab == "grafica"      else ""
    du_on = "on" if tab == "deudas"       else ""
    h_disp  = "" if tab == "historial"    else "display:none"
    d_disp  = "" if tab == "dispositivos" else "display:none"
    g_disp  = "" if tab == "grafica"      else "display:none"
    du_disp = "" if tab == "deudas"       else "display:none"

    return HTMLResponse(f"""<!DOCTYPE html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Cache-Control" content="no-store, no-cache, must-revalidate">
<meta http-equiv="Pragma" content="no-cache">
<title>AutoCall &#8212; Panel</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml;base64,PHN2ZyB2aWV3Qm94PSIwIDAgMzIgMzIiIHhtbG5zPSJodHRwOi8vd3d3LnczLm9yZy8yMDAwL3N2ZyI+CiAgPGRlZnM+CiAgICA8bGluZWFyR3JhZGllbnQgaWQ9ImJnIiB4MT0iMCIgeTE9IjAiIHgyPSIxIiB5Mj0iMSI+CiAgICAgIDxzdG9wIG9mZnNldD0iMCUiIHN0b3AtY29sb3I9IiMyQzBFOTAiLz4KICAgICAgPHN0b3Agb2Zmc2V0PSIxMDAlIiBzdG9wLWNvbG9yPSIjMDkwMzFFIi8+CiAgICA8L2xpbmVhckdyYWRpZW50PgogICAgPGxpbmVhckdyYWRpZW50IGlkPSJpY28iIHgxPSIwIiB5MT0iMCIgeDI9IjAuNyIgeTI9IjEiPgogICAgICA8c3RvcCBvZmZzZXQ9IjAlIiBzdG9wLWNvbG9yPSIjRUFCMEZGIi8+CiAgICAgIDxzdG9wIG9mZnNldD0iMTAwJSIgc3RvcC1jb2xvcj0iIzkwNDBFOCIvPgogICAgPC9saW5lYXJHcmFkaWVudD4KICAgIDxsaW5lYXJHcmFkaWVudCBpZD0ic2lnIiB4MT0iMCIgeTE9IjAiIHgyPSIxIiB5Mj0iMSI+CiAgICAgIDxzdG9wIG9mZnNldD0iMCUiIHN0b3AtY29sb3I9IiNEMDgwRkYiLz4KICAgICAgPHN0b3Agb2Zmc2V0PSIxMDAlIiBzdG9wLWNvbG9yPSIjNzAyMEMwIi8+CiAgICA8L2xpbmVhckdyYWRpZW50PgogICAgPGZpbHRlciBpZD0iZ2xvdyIgeD0iLTMwJSIgeT0iLTMwJSIgd2lkdGg9IjE2MCUiIGhlaWdodD0iMTYwJSI+CiAgICAgIDxmZUdhdXNzaWFuQmx1ciBzdGREZXZpYXRpb249IjEuMiIgcmVzdWx0PSJibHVyIi8+CiAgICAgIDxmZU1lcmdlPjxmZU1lcmdlTm9kZSBpbj0iYmx1ciIvPjxmZU1lcmdlTm9kZSBpbj0iU291cmNlR3JhcGhpYyIvPjwvZmVNZXJnZT4KICAgIDwvZmlsdGVyPgogIDwvZGVmcz4KCiAgPHJlY3Qgd2lkdGg9IjMyIiBoZWlnaHQ9IjMyIiByeD0iOCIgZmlsbD0idXJsKCNiZykiLz4KICA8cmVjdCB4PSIxIiB5PSIxIiB3aWR0aD0iMzAiIGhlaWdodD0iMzAiIHJ4PSI3LjIiIGZpbGw9Im5vbmUiCiAgICAgICAgc3Ryb2tlPSIjNjgyMEMwIiBzdHJva2Utd2lkdGg9IjEiIG9wYWNpdHk9IjAuNTUiLz4KCiAgPHBhdGggZmlsdGVyPSJ1cmwoI2dsb3cpIiBmaWxsPSJ1cmwoI2ljbykiCiAgICBkPSJNOS41IDEyLjIgQzkuMiAxMC44IDEwLjMgOSAxMS44IDguNCBMMTMuNiA3LjggTDE1LjggMTIuNiBMMTMuNiAxNC4xCiAgICAgICBDMTQuNiAxNi4xIDE2LjIgMTcuNyAxOC4yIDE4LjYgTDE5LjggMTYuNiBMMjQuNCAxOC42IEwyMy44IDIwLjYKICAgICAgIEMyMy4yIDIyLjIgMjEuMSAyMy4xIDE5LjQgMjIuNCBDMTMuMiAyMC4wIDkuMCAxNi4wIDkuNSAxMi4yIFoiLz4KCiAgPHBhdGggZmlsbD0ibm9uZSIgc3Ryb2tlPSJ1cmwoI3NpZykiIHN0cm9rZS13aWR0aD0iMi4yIgogICAgICAgIHN0cm9rZS1saW5lY2FwPSJyb3VuZCIgb3BhY2l0eT0iMC45IgogICAgICAgIGQ9Ik0gMjAuNSAxMCBBIDUgNSAwIDAgMSAyNC42IDE0LjQiLz4KCiAgPHBhdGggZmlsbD0ibm9uZSIgc3Ryb2tlPSJ1cmwoI3NpZykiIHN0cm9rZS13aWR0aD0iMS42IgogICAgICAgIHN0cm9rZS1saW5lY2FwPSJyb3VuZCIgb3BhY2l0eT0iMC41IgogICAgICAgIGQ9Ik0gMjIgNyBBIDguNSA4LjUgMCAwIDEgMjggMTQiLz4KCiAgPGNpcmNsZSBjeD0iMjAuNSIgY3k9IjEwIiByPSIxLjQiIGZpbGw9IiNFMEEwRkYiIG9wYWNpdHk9IjAuOSIvPgo8L3N2Zz4K"/>
<script src="https://unpkg.com/twemoji@14.0.2/dist/twemoji.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/qrcodejs@1.0.0/qrcode.min.js"></script>
<style>
{CSS_BASE}
.chart-wrap{{padding:20px 16px 44px;max-width:1040px;margin:0 auto}}
/* Contador grande HOY */
.hoy-hero{{
  background:linear-gradient(160deg,#120830 0%,#0A0420 100%);
  border:1px solid rgba(144,64,240,.35);border-radius:20px;
  padding:24px 20px 20px;text-align:center;margin-bottom:16px;
  position:relative;overflow:hidden;
  box-shadow:0 8px 32px rgba(144,64,240,.2)
}}
.hoy-hero::before{{
  content:'';position:absolute;top:0;left:0;right:0;height:2px;
  background:linear-gradient(90deg,transparent,#B060FF 50%,transparent)
}}
.hoy-label{{font-size:11px;font-weight:700;letter-spacing:.15em;text-transform:uppercase;
            color:#9080B0;margin-bottom:8px}}
.hoy-num{{font-size:72px;font-weight:900;line-height:1;color:#C880FF;
          letter-spacing:-3px;margin-bottom:4px}}
.hoy-sub{{font-size:12px;color:#9080B0}}
@keyframes hoyRotate{{0%{{transform:rotate(0deg)}}100%{{transform:rotate(360deg)}}}}
.hoy-border-wrap{{
  position:relative;border-radius:14px;padding:2px;overflow:hidden;
  flex:2;min-width:140px;
  background:linear-gradient(160deg,#120830 0%,#0A0420 100%)
}}
.hoy-border-wrap::before{{
  content:'';position:absolute;
  width:200%;height:200%;top:-50%;left:-50%;
  background:conic-gradient(transparent 0deg,transparent 148deg,var(--hoy-c1,#6820C8) 182deg,var(--hoy-c2,#B060FF) 210deg,var(--hoy-c3,#E070FF) 228deg,var(--hoy-c2,#B060FF) 250deg,var(--hoy-c1,#6820C8) 278deg,transparent 312deg,transparent 360deg);
  animation:hoyRotate var(--hoy-spd,3s) linear infinite;z-index:0
}}
.hoy-border-wrap .stat-card{{position:relative;z-index:1;flex:unset!important;min-width:unset!important}}
.hoy-live{{display:inline-flex;align-items:center;gap:5px;
           background:rgba(0,200,128,.1);border:1px solid rgba(0,200,128,.25);
           border-radius:20px;padding:3px 10px;font-size:10px;
           font-weight:700;color:#00C880;letter-spacing:.08em;margin-top:8px}}
.hoy-dot{{width:6px;height:6px;border-radius:50%;background:#00C880;
          animation:pulse 1.6s ease-in-out infinite}}
/* Fila de stats secundarios */
.stat-row{{display:flex;gap:12px;flex-wrap:wrap;margin-bottom:20px}}
.stat-card{{
  background:rgba(14,8,40,.8);
  border:1px solid var(--brd);border-radius:14px;
  padding:16px 18px;flex:1;min-width:110px;
  text-align:center;position:relative;overflow:hidden
}}
.stat-card::before{{
  content:'';position:absolute;top:0;left:0;right:0;height:2px;
  background:linear-gradient(90deg,transparent 10%,var(--p2) 50%,transparent 90%)
}}
.stat-ico{{font-size:24px;margin-bottom:8px;display:block;opacity:1;
           filter:drop-shadow(0 0 8px rgba(176,96,255,.5))}}
.stat-num{{font-size:32px;font-weight:900;line-height:1;color:#B060FF;
           margin-bottom:5px;letter-spacing:-1px}}
.stat-lbl{{font-size:10px;color:var(--t2);font-weight:700;letter-spacing:.08em;text-transform:uppercase}}
.chart-box{{
  background:linear-gradient(160deg,#0E0828 0%,#08051A 50%,#0A0520 100%);
  border:1px solid var(--brd);border-radius:22px;
  padding:28px 28px 24px;position:relative;overflow:hidden;
  box-shadow:0 12px 56px rgba(0,0,0,.55),
             0 0 0 1px rgba(144,64,240,.06),
             inset 0 1px 0 rgba(176,96,255,.12)
}}
.chart-box::before{{
  content:'';position:absolute;top:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent 5%,rgba(144,64,240,.5) 30%,rgba(192,80,255,.9) 50%,rgba(144,64,240,.5) 70%,transparent 95%)
}}
.chart-box::after{{
  content:'';position:absolute;top:-120px;right:-100px;
  width:420px;height:420px;border-radius:50%;
  background:radial-gradient(circle,rgba(144,64,240,.09) 0%,transparent 65%);
  pointer-events:none
}}
.chart-header{{
  display:flex;align-items:flex-start;justify-content:space-between;
  gap:20px;margin-bottom:28px;position:relative;z-index:1
}}
.chart-title-wrap{{min-width:0}}
.chart-title{{font-size:17px;font-weight:800;color:var(--t1);margin-bottom:5px;letter-spacing:-.02em}}
.chart-sub{{font-size:12px;color:var(--t2);font-weight:500}}
.range-btns{{
  display:flex;gap:3px;
  background:rgba(6,6,26,.7);
  border:1px solid var(--brd);border-radius:30px;padding:5px;
  flex-shrink:0;align-self:flex-start
}}
.rbtn{{
  background:transparent;border:none;border-radius:24px;
  color:var(--t2);font-size:12px;padding:7px 20px;
  cursor:pointer;font-weight:700;transition:.18s;white-space:nowrap;
  position:relative
}}
.rbtn.on{{
  background:linear-gradient(135deg,#2E1070 0%,#420E90 100%);
  color:var(--p3);
  box-shadow:0 2px 14px rgba(144,64,240,.4),0 0 0 1px rgba(144,64,240,.25)
}}
.rbtn:hover:not(.on){{color:var(--t1);background:rgba(144,64,240,.12)}}
/* Tabla de llamadas por día */
.day-table{{width:100%;border-collapse:collapse;margin-top:4px}}
.day-table thead th{{font-size:10px;font-weight:700;letter-spacing:.1em;text-transform:uppercase;
                     color:var(--t3);padding:0 8px 10px;text-align:left;border-bottom:1px solid rgba(144,64,240,.15)}}
.day-table thead th:last-child{{width:40%}}
.day-table thead th.th-num{{text-align:right;padding-right:16px}}
.day-table tbody tr{{transition:background .15s}}
.day-table tbody tr:hover{{background:rgba(144,64,240,.06)}}
.dt-date{{padding:11px 8px;font-size:13px;font-weight:600;color:var(--t2);white-space:nowrap;width:140px}}
.dt-weekday{{display:inline-block;font-size:9px;font-weight:700;letter-spacing:.06em;text-transform:uppercase;color:var(--t3);background:rgba(144,64,240,.1);border-radius:5px;padding:2px 5px;margin-left:6px;vertical-align:middle}}
.dt-num{{text-align:right;padding:11px 16px 11px 8px;font-size:18px;font-weight:900;
         color:#B060FF;letter-spacing:-0.5px;white-space:nowrap}}
.dt-bar-cell{{padding:11px 8px;vertical-align:middle}}
.dt-bar{{height:8px;border-radius:4px;background:linear-gradient(90deg,#6030C0,#C060FF);
         min-width:4px;transition:width .4s ease;display:inline-block;vertical-align:middle}}
.dt-pct{{font-size:10px;color:var(--t3);margin-left:8px;vertical-align:middle}}
.dt-badge{{font-size:9px;font-weight:700;letter-spacing:.08em;padding:2px 7px;
           border-radius:10px;margin-left:7px;vertical-align:middle}}
.dt-b-hoy{{background:rgba(176,96,255,.2);color:#C880FF;border:1px solid rgba(176,96,255,.35)}}
.dt-b-ayer{{background:rgba(0,200,128,.1);color:#00C880;border:1px solid rgba(0,200,128,.25)}}
.day-table tr.dt-today .dt-num{{color:#C880FF;font-size:22px}}
.day-table tr.dt-today .dt-bar{{background:linear-gradient(90deg,#8040E0,#E090FF)}}
.day-table tr.dt-ayer .dt-num{{color:#80D0B0}}
.day-table tr:not(:last-child){{border-bottom:1px solid rgba(28,14,58,.5)}}
/* Gráfico CSS puro — sin Chart.js (mantenido para rangos 3m/6m) */
.bars-wrap{{height:220px;display:flex;align-items:flex-end;gap:5px;padding:4px 0 0;position:relative;z-index:1}}
.bar-col{{flex:1;display:flex;flex-direction:column;align-items:center;gap:4px;height:100%;min-width:0}}
.bar-bg{{flex:1;display:flex;align-items:flex-end;width:100%;min-height:0}}
.bar-fill{{width:100%;border-radius:5px 5px 2px 2px;background:rgba(144,64,240,.6);
           transition:height .5s cubic-bezier(.4,0,.2,1);min-height:2px}}
.bar-fill.today{{background:rgba(200,100,255,.95);box-shadow:0 0 16px rgba(176,96,255,.45)}}
.bar-num{{font-size:10px;color:#B060FF;font-weight:700;min-height:14px;text-align:center;line-height:14px}}
.bar-lbl{{font-size:9px;color:#7060A0;white-space:nowrap;text-align:center;overflow:hidden;text-overflow:ellipsis;max-width:100%}}
.bar-fill.bar-zero{{background:rgba(144,64,240,.12);min-height:0 !important;height:2px !important}}
.bars-wrap::-webkit-scrollbar{{height:3px}}
.bars-wrap::-webkit-scrollbar-thumb{{background:rgba(144,64,240,.4);border-radius:3px}}
.bars-wrap::-webkit-scrollbar-track{{background:transparent}}
.debt-hero{{padding:18px 18px 16px;background:linear-gradient(175deg,#0D0828 0%,#07041A 100%);border-bottom:1px solid var(--brd);display:flex;justify-content:space-between;align-items:center;gap:14px}}
.debt-hero-lbl{{font-size:10px;color:var(--t3);text-transform:uppercase;letter-spacing:.12em;font-weight:700;margin-bottom:6px}}
.debt-hero-amt{{font-size:36px;font-weight:900;color:#DCA000;letter-spacing:-1.5px;line-height:1}}
.debt-hero-sub{{font-size:11px;color:var(--t3);margin-top:5px;font-weight:600}}
.sec-links-row{{display:flex;gap:8px;padding:8px 16px 20px;justify-content:center}}
.sec-link{{background:none;border:1px solid var(--brd);color:var(--t3);border-radius:10px;font-size:11px;font-weight:600;padding:8px 14px;cursor:pointer;transition:.15s}}
.sec-link:hover{{color:var(--t2);border-color:var(--brd2)}}
.sec-view-hdr{{display:flex;align-items:center;gap:12px;padding:14px 16px;border-bottom:1px solid var(--brd)}}
.sec-back-btn{{background:none;border:none;color:var(--p2);font-size:14px;font-weight:700;cursor:pointer;padding:0}}
.sec-view-title{{font-size:14px;font-weight:800;color:var(--t1)}}
.cl-card-top{{display:flex;align-items:center;gap:11px;margin-bottom:11px}}
.cl-card-info{{flex:1;min-width:0}}
.cl-debt-remaining{{font-size:26px;font-weight:900;letter-spacing:-1px;line-height:1;color:#DCA000;margin-bottom:3px}}
.cl-debt-remaining.paid{{color:#00C880}}
.cl-debt-remaining.zero{{color:var(--t3);font-size:16px;font-weight:600}}
.cl-debt-of{{font-size:11px;color:var(--t3);font-weight:600;margin-bottom:7px}}
.cl-debt-of.paid{{color:rgba(0,200,128,.8)}}
.cl-debt-bar{{height:4px;background:rgba(255,255,255,.07);border-radius:4px;overflow:hidden;margin-bottom:5px}}
.cl-debt-fill{{height:100%;background:linear-gradient(90deg,var(--p),var(--p2));border-radius:4px}}
.cl-debt-abonado{{font-size:10px;color:#34D399;font-weight:700}}
.ficha-collapse-toggle{{width:100%;background:none;border:none;border-top:1px solid var(--brd);color:var(--t3);font-size:11px;font-weight:600;padding:12px 16px;cursor:pointer;text-align:left;display:flex;justify-content:space-between;align-items:center}}
.ficha-collapse-toggle:hover{{color:var(--t2)}}
.ficha-collapsible{{overflow:hidden;transition:max-height .3s ease}}
.ficha-collapsible.collapsed{{max-height:0!important}}

/* ══════════════════════════════════════════════════════════
   MODO CLARO v3 — sistema de capas (11/2026)
   Jerarquía: body(#D8CCFF) → sect(lavanda) → card(blanco)
   → input(tintado) → heroes(morado sólido)
   ══════════════════════════════════════════════════════════ */
body.light{{
  --bg:#D8CBFF;--bg2:#C8BAEE;--bg3:#F5F0FF;
  --brd:#A898D8;--brd2:#8878B8;
  --p:#5008B8;--p2:#38049A;--p3:#7020CC;
  --grn:#007840;--t1:#060120;--t2:#180650;--t3:#3E2C78;
  background:linear-gradient(160deg,#CDC0FF 0%,#D8CBFF 50%,#C8BBEF 100%)}}

/* ── Header — blanco cristalino con sombra lavanda ── */
body.light .hdr{{
  background:linear-gradient(180deg,#FFFFFF 0%,#F8F2FF 100%);
  border-bottom:2px solid #B8A8E0;
  box-shadow:0 4px 32px rgba(80,8,184,.16),0 1px 0 rgba(184,168,224,.6)}}
body.light .hdr h1{{
  background:linear-gradient(90deg,#38049A 0%,#7020CC 100%);
  -webkit-background-clip:text;-webkit-text-fill-color:transparent;
  background-clip:text;color:#38049A}}
body.light .hdr p{{color:var(--t3)}}
body.light .ico{{filter:drop-shadow(0 0 8px rgba(112,32,204,.4))}}
body.light .badge{{
  background:linear-gradient(135deg,#5008B8 0%,#7020CC 100%);
  border-color:#38049A;color:#FFFFFF;
  box-shadow:0 2px 12px rgba(80,8,184,.4)}}
body.light .logout{{color:var(--t3)}}
body.light .logout:hover{{color:var(--p);background:rgba(80,8,184,.08)}}

/* ── Theme toggle modo claro — cielo solar ── */
body.light #theme-toggle{{
  background:linear-gradient(135deg,#FFF3C0 0%,#FFE070 50%,#FFB800 100%);
  border-color:rgba(220,150,0,.55);
  box-shadow:0 2px 18px rgba(220,150,0,.45),
             0 0 0 1px rgba(255,210,0,.2),
             inset 0 1px 0 rgba(255,255,255,.85)}}
/* Estrellas desaparecen */
body.light #theme-toggle::before{{opacity:0}}
/* Aurora desaparece */
body.light #theme-toggle::after{{opacity:0}}
/* Thumb se va a la derecha y se convierte en sol */
body.light .tt-thumb{{
  left:calc(100% - 34px);
  background:linear-gradient(135deg,#FF8C00 0%,#FFB800 50%,#FFD800 100%);
  box-shadow:0 2px 14px rgba(255,160,0,.75),
             0 0 24px rgba(255,200,0,.35),
             0 0 0 3px rgba(255,180,0,.22),
             inset 0 1px 0 rgba(255,255,255,.45)}}
/* Luna se oculta con escala */
/* Luna aparece a la izquierda en modo claro (indica "volver a noche") */
body.light .tt-moon{{opacity:.85;transform:translateY(-50%) scale(1) rotate(0deg)}}
/* Sol se oculta a la derecha cuando ya estamos en modo claro */
body.light .tt-sun{{opacity:0;transform:translateY(-50%) scale(.4) rotate(30deg)}}

/* ── Tabs — sobre gradiente lavanda ── */
body.light .tabs{{
  background:linear-gradient(180deg,#C8BAEE 0%,#D0C4F8 100%);
  border-bottom:2px solid #A898D8}}
body.light .tab{{
  background:rgba(255,255,255,.18);color:var(--t3);
  border-color:transparent}}
body.light .tab:hover{{background:rgba(255,255,255,.45);color:var(--p)}}
body.light .tab.on{{
  background:linear-gradient(180deg,#FFFFFF 0%,#FAF5FF 100%);
  color:var(--p);border-color:#A898D8;
  box-shadow:inset 0 -3px 0 var(--p),0 -4px 16px rgba(80,8,184,.12)}}

/* ── SECCIÓN CONTENEDOR — lavanda, NO blanco ── */
body.light .sect{{
  background:linear-gradient(180deg,#E8E0FF 0%,#E0D8FF 100%);
  border-color:#A898D8;
  box-shadow:0 4px 28px rgba(80,8,184,.12)}}

/* ── Búsqueda — fondo tintado ── */
body.light .srch input{{
  background:#F2ECFF;border-color:#B0A0D8;color:var(--t1);
  box-shadow:inset 0 1px 3px rgba(80,8,184,.06)}}
body.light .srch input:focus{{border-color:var(--p);box-shadow:0 0 0 3px rgba(80,8,184,.14),inset 0 1px 3px rgba(80,8,184,.04)}}

/* ── Call cards — blancas sobre lavanda = profundidad real ── */
body.light .call-card{{
  background:#FFFFFF;border-color:#B0A0D8;
  border-left:3px solid rgba(80,8,184,.55);
  box-shadow:0 2px 10px rgba(80,8,184,.1),0 0 0 1px rgba(176,160,216,.2)}}
body.light .cc-num{{color:var(--t1)}}
body.light .cc-dur{{color:var(--t3)}}
body.light .cc-ts{{color:var(--t3)}}

/* ── Day headers — morado medio, claramente separados ── */
body.light .day-hdr{{
  background:linear-gradient(135deg,#A898D8 0%,#BEB0E8 100%)!important}}
body.light .g-today .day-hdr{{
  background:linear-gradient(135deg,#8060C8 0%,#A888E0 100%)!important;
  border-left:4px solid var(--p)}}
body.light .g-ayer .day-hdr{{
  background:linear-gradient(135deg,#7090C8 0%,#90B0E0 100%)!important;
  border-left:4px solid #3870D0}}
body.light .dh-day-num{{color:#FFFFFF}}
body.light .g-today .dh-day-num{{color:#FFFFFF}}
body.light .dh-month{{color:rgba(255,255,255,.85)}}
body.light .g-today .dh-month{{color:rgba(255,255,255,.95)}}
body.light .g-ayer .dh-month{{color:rgba(255,255,255,.9)}}
body.light .day-group:not(.g-today):not(.g-ayer) .dh-month{{color:rgba(255,255,255,.75)}}
body.light .dh-stat{{color:rgba(255,255,255,.8)}}
body.light .dh-stat b{{color:#FFFFFF}}
body.light .dh-weekday{{color:rgba(255,255,255,.7)}}
body.light .dh-count-lbl{{color:rgba(255,255,255,.7)}}
body.light .dh-chevron{{color:rgba(255,255,255,.85)}}
body.light .day-calls{{border-top-color:#C0B2E8}}
body.light .ver-mas-btn{{background:#E8E0FF;color:var(--t2);border-color:#B0A0D8}}
body.light .month-hdr{{background:linear-gradient(135deg,#EDE5FF 0%,#E0D6FF 100%);border-color:#B0A0D8;box-shadow:0 3px 16px rgba(80,8,184,.1)}}
body.light .month-hdr::before{{background:linear-gradient(180deg,#9040E0,#4010A0)}}
body.light .month-hdr::after{{background:linear-gradient(90deg,rgba(130,60,220,.2),transparent)}}
body.light .month-group.open .month-hdr{{border-bottom-color:#C8B8F0;box-shadow:0 6px 24px rgba(80,8,184,.18)}}
body.light .mh-name{{background:linear-gradient(90deg,#4A00C0,#8030E0);-webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text}}
body.light .mh-year{{color:rgba(80,8,184,.55);font-weight:700}}
body.light .mh-cnt{{color:var(--p);text-shadow:none}}
body.light .mh-cnt-lbl{{color:var(--t3)}}
body.light .mh-chv{{color:rgba(80,8,184,.5)}}
body.light .month-group.open .mh-chv{{color:var(--p)}}
body.light .month-days{{border-color:#B0A0D8;background:rgba(240,235,255,.5)}}

/* ── Stats badge ── */
body.light .sv{{
  background:linear-gradient(135deg,var(--p),var(--p3));
  border-color:var(--p2);color:#FFFFFF;
  box-shadow:0 2px 10px rgba(80,8,184,.35)}}

/* ── Tabla ── */
body.light .wrap table{{background:#F5F0FF}}
body.light th{{background:#D8CCFF;color:var(--t2);border-color:#B0A0D8}}
body.light td{{border-color:#C0B0E0;color:var(--t1)}}

/* ── Tarjetas flotantes sobre sección lavanda ── */
body.light .cl-card{{background:#FFFFFF;border-color:#B0A0D8;box-shadow:0 3px 16px rgba(80,8,184,.12),0 0 0 1px rgba(176,160,216,.2)}}
body.light .ac-entry{{background:#FFFFFF;border-color:#B0A0D8;box-shadow:0 2px 12px rgba(80,8,184,.1)}}
body.light .ac-card{{background:#FFFFFF;border-color:#B0A0D8;box-shadow:0 2px 12px rgba(80,8,184,.1)}}
body.light .dev-card{{background:#FFFFFF;border-color:#B0A0D8;box-shadow:0 3px 16px rgba(80,8,184,.12),0 0 0 1px rgba(176,160,216,.2)}}
body.light .dv-card{{background:#FFFFFF;border-color:#B0A0D8;box-shadow:0 3px 16px rgba(80,8,184,.12)}}
body.light .dv-code{{color:#5008B8}}
body.light .dv-edit-form{{background:rgba(80,8,184,.04);border-color:#D0C0F0}}
body.light .dv-stats-row{{border-color:#E8DFF8}}
body.light .dv-modal{{background:linear-gradient(165deg,#F0ECFF,#E8E0FF);border-color:#B0A0D8}}
body.light .dv-modal-close{{background:rgba(0,0,0,.07);color:var(--t1)}}
body.light .dv-modal-cancel{{background:rgba(0,0,0,.04);border-color:#B0A0D8}}

/* ── Inputs tintados ── */
body.light .ac-inp{{background:#F2ECFF;border-color:#B0A0D8;color:var(--t1)}}
body.light .note-inp{{background:#F2ECFF;border-color:#B0A0D8;color:var(--t1)}}
body.light .note-inp:focus{{border-color:var(--p);box-shadow:0 0 0 3px rgba(80,8,184,.14)}}
body.light .abono-amt-inp{{background:#F2ECFF;border-color:#B0A0D8;color:var(--t1)}}
body.light .abono-note-inp{{background:#F2ECFF;border-color:#B0A0D8;color:var(--t1)}}
body.light .abono-amt-inp::placeholder{{color:var(--t3)}}
body.light .abono-note-inp::placeholder{{color:var(--t3)}}
body.light .ac-srch{{background:#F2ECFF;border-color:#B0A0D8;color:var(--t1)}}
body.light .notes-ta{{background:#F2ECFF;border-color:#B0A0D8;color:var(--t1)}}
body.light .debt-quick-inp{{background:#F2ECFF;border-color:rgba(80,8,184,.4);color:var(--t1)}}
body.light .abono-row{{background:#E8E0FF;border-color:#B0A0D8}}

/* ── Modales bottom-sheet — tintados ── */
body.light .modal-box{{background:#F5F0FF;border-color:#B0A0D8;box-shadow:0 20px 60px rgba(0,0,0,.22)}}
body.light .csv-modal{{background:#F5F0FF;border-color:#B0A0D8;box-shadow:0 -20px 64px rgba(60,0,180,.2)}}
body.light .csv-opt{{background:#E8E0FF;border-color:#B0A0D8}}
body.light .csv-opt.sel{{border-color:var(--p);background:rgba(80,8,184,.1)}}
body.light .csv-opt-txt{{color:var(--t1)}}
body.light .csv-day-chip{{background:#E8E0FF;border-color:#B0A0D8;color:var(--t2)}}
body.light .csv-day-chip.sel{{background:var(--p);color:#fff;border-color:var(--p);box-shadow:0 2px 10px rgba(80,8,184,.4)}}
body.light .csv-dev-chip{{background:#E8E0FF;border-color:#B0A0D8;color:var(--t2)}}
body.light .csv-dev-chip.sel{{background:var(--p);color:#fff;border-color:var(--p);box-shadow:0 2px 10px rgba(80,8,184,.4)}}
body.light .csv-no-btn{{border-color:#B0A0D8;color:var(--t2)}}
body.light .sch-modal{{background:#F5F0FF;border-color:#B0A0D8;box-shadow:0 -20px 64px rgba(60,0,180,.2)}}
body.light .cl-modal{{background:#F5F0FF;border-color:#B0A0D8;box-shadow:0 -20px 64px rgba(60,0,180,.2)}}
body.light .ac-modal{{background:#F5F0FF;border-color:#B0A0D8;box-shadow:0 -20px 64px rgba(60,0,180,.2)}}
body.light .ac-drag{{background:#9880C0}}
body.light .ac-cancel{{border-color:#B0A0D8;color:var(--t2)}}

/* ════════════════════════════════════════════
   GRÁFICA — rediseño completo modo claro
   ════════════════════════════════════════════ */
/* Wrap: fondo lavanda para aislar el área de gráfica */
body.light .chart-wrap{{
  background:linear-gradient(180deg,#E0D8FF 0%,#D8CCFF 100%);
  border-radius:0 0 12px 12px}}
/* HOY — hero con gradiente morado profundo + glow */
body.light .hoy-hero{{
  background:linear-gradient(135deg,#3A089A 0%,#5A10C0 40%,#7828D4 80%,#9040E0 100%);
  border-color:rgba(80,8,184,.6);
  box-shadow:0 10px 40px rgba(80,8,184,.5),
             0 2px 0 rgba(120,40,210,.4),
             inset 0 1px 0 rgba(255,255,255,.12)}}
body.light .hoy-hero::before{{
  background:linear-gradient(90deg,transparent,rgba(255,255,255,.18) 50%,transparent)}}
body.light .hoy-num{{color:#FFFFFF;text-shadow:0 2px 16px rgba(0,0,0,.3)}}
body.light .hoy-label{{color:rgba(255,255,255,.92)}}
body.light .hoy-sub{{color:rgba(255,255,255,.65)}}
body.light .hoy-border-wrap{{
  background:linear-gradient(135deg,#3A089A 0%,#5A10C0 40%,#7828D4 80%,#9040E0 100%)}}
body.light .hoy-border-wrap::before{{
  background:conic-gradient(transparent 0deg,transparent 148deg,var(--hoy-c1,rgba(255,180,255,.5)) 182deg,var(--hoy-c2,rgba(255,255,255,.9)) 210deg,var(--hoy-c3,rgba(230,180,255,.95)) 228deg,var(--hoy-c2,rgba(255,255,255,.9)) 250deg,var(--hoy-c1,rgba(255,180,255,.5)) 278deg,transparent 312deg,transparent 360deg)}}
body.light .hoy-border-wrap .stat-card{{
  background:linear-gradient(135deg,#3A089A 0%,#5A10C0 40%,#7828D4 80%,#9040E0 100%)!important;
  border:none!important;box-shadow:none!important}}
/* HOY — móvil: ocupa fila completa, los 3 stats van debajo */
@media(max-width:520px){{
  .hoy-border-wrap{{flex:1 1 100%;min-width:unset}}
  .stat-row>div:last-child{{flex:1 1 100%}}
  /* Chart header: title + range buttons apilados verticalmente */
  .chart-header{{flex-direction:column;gap:8px;margin-bottom:16px}}
  .range-btns{{align-self:stretch;justify-content:space-between}}
  .rbtn{{padding:6px 0;font-size:11px;flex:1;text-align:center}}
  /* Chart box: menos padding en móvil */
  .chart-box{{padding:16px 12px 18px}}
  .chart-wrap{{padding:14px 10px 28px}}
  /* Nav tabs: ligeramente más compactos */
  .tabs{{padding:8px 8px 0;gap:2px}}
  .tab{{padding:7px 9px;font-size:11px;gap:3px}}
  .ti{{width:16px;height:16px}}
  /* Tabla día: ocultar badge weekday en pantallas pequeñas */
  .dt-weekday{{display:none}}
  .dt-pct{{display:none}}
  .dt-date{{width:auto;font-size:12px}}
  .dt-num{{font-size:16px;padding:9px 10px 9px 4px}}
}}
/* Stat cards — lavanda con borde izquierdo de color vivido */
body.light .stat-card{{
  background:linear-gradient(135deg,#F0E8FF 0%,#E8DCFF 100%);
  border:1px solid #B0A0D8;border-left:4px solid var(--p3);
  box-shadow:0 4px 20px rgba(80,8,184,.14),
             0 0 0 1px rgba(176,160,216,.3)}}
body.light .stat-card::before{{
  background:linear-gradient(90deg,transparent 5%,rgba(80,8,184,.4) 50%,transparent 95%)}}
body.light .stat-num{{color:var(--p);font-weight:900;font-size:34px}}
body.light .stat-ico{{opacity:.85}}
body.light .stat-lbl{{color:var(--t3);font-weight:700}}
/* Chart box — gradiente lavanda, NO blanco */
body.light .chart-box{{
  background:linear-gradient(165deg,#EDE4FF 0%,#E4D8FF 50%,#DDD2FF 100%);
  border:1px solid #A898D8;
  box-shadow:0 6px 32px rgba(80,8,184,.14),
             0 0 0 1px rgba(168,152,216,.4),
             inset 0 1px 0 rgba(255,255,255,.5)}}
body.light .chart-box::before{{
  background:linear-gradient(90deg,transparent 5%,rgba(80,8,184,.5) 30%,rgba(120,32,220,.8) 50%,rgba(80,8,184,.5) 70%,transparent 95%)}}
body.light .chart-box::after{{
  background:radial-gradient(circle,rgba(80,8,184,.06) 0%,transparent 65%)}}
body.light .chart-title{{color:var(--t1);font-weight:800}}
body.light .chart-sub{{color:var(--t3)}}
/* Range buttons — integrados en el chart box */
body.light .range-btns{{
  background:rgba(255,255,255,.35);border-color:#A898D8;
  backdrop-filter:blur(4px)}}
body.light .rbtn{{color:var(--t2)}}
body.light .rbtn.on{{
  background:linear-gradient(135deg,#3A089A 0%,#7020CC 100%);
  color:#fff;box-shadow:0 2px 16px rgba(80,8,184,.5)}}
body.light .rbtn:hover:not(.on){{color:var(--p);background:rgba(80,8,184,.12)}}
/* Barras — más vividas */
body.light .bar-bg{{background:rgba(80,8,184,.1)}}
body.light .bar-fill{{
  background:linear-gradient(180deg,#9030E8 0%,#5A10C0 100%);
  box-shadow:0 -2px 8px rgba(80,8,184,.3)}}
body.light .bar-fill.today{{
  background:linear-gradient(180deg,#00D870 0%,#007840 100%);
  box-shadow:0 -2px 10px rgba(0,200,100,.45),0 0 16px rgba(0,200,100,.25)}}
body.light .bar-fill.bar-zero{{background:rgba(80,8,184,.12);box-shadow:none}}
body.light .bar-num{{color:var(--p);font-weight:800}}
body.light .bar-lbl{{color:var(--t3)}}
/* Tabla días — sobre lavanda */
body.light .dt-row:nth-child(even){{background:rgba(255,255,255,.35)}}
body.light .dt-row{{color:var(--t1)}}
body.light .dt-num{{color:var(--p);font-weight:900}}
body.light .dt-bar{{background:linear-gradient(90deg,var(--p2),var(--p3))}}
body.light .dt-b-hoy{{
  background:rgba(80,8,184,.14);color:var(--p);
  border-color:rgba(80,8,184,.32)}}
body.light .dt-b-ayer{{
  background:rgba(0,120,64,.11);color:#007840;
  border-color:rgba(0,120,64,.28)}}
body.light .day-table thead th{{
  color:var(--t3);border-bottom-color:#A898D8}}
body.light .day-table tr:not(:last-child){{border-bottom-color:rgba(168,152,216,.4)}}
body.light .day-table tbody tr:hover{{background:rgba(255,255,255,.4)}}
body.light .dt-weekday{{
  background:rgba(80,8,184,.1);color:var(--t3)}}
body.light .dt-date{{color:var(--t2)}}
body.light .dt-pct{{color:var(--t3)}}
body.light .day-table tr.dt-today .dt-num{{color:var(--p);font-size:22px}}
body.light .day-table tr.dt-ayer .dt-num{{color:#007840}}

/* ── Cobros hero ── */
body.light .ac-hero{{
  background:linear-gradient(135deg,#E0D4FF 0%,#C8B8F0 100%);
  border-bottom:1px solid #A898D8}}
body.light .ac-pill.pend{{background:rgba(80,8,184,.1);border:1px solid rgba(80,8,184,.24)}}
body.light .ac-pill.paid{{background:rgba(0,120,64,.09);border:1px solid rgba(0,120,64,.24)}}
body.light .ac-pill.pend .ac-pill-amt{{color:#6808A8}}
body.light .ac-pill-lbl{{color:var(--t3)}}
body.light .ac-vt{{background:#E8E0FF;color:var(--t2);border-color:#B0A0D8}}
body.light .ac-vt.on{{
  background:linear-gradient(135deg,var(--p),var(--p3));
  color:#fff;box-shadow:0 2px 10px rgba(80,8,184,.35)}}
body.light .ac-view-wrap{{background:rgba(80,8,184,.06);border-bottom-color:#B0A0D8}}
body.light .ac-toggle{{background:rgba(80,8,184,.1);border-color:rgba(80,8,184,.24);color:var(--p)}}
body.light .ac-edit{{background:rgba(50,80,220,.09);border-color:rgba(50,80,220,.2);color:#2850C8}}
body.light .ac-ficha-link{{background:rgba(80,8,184,.09);border-color:rgba(80,8,184,.2);color:var(--p)}}

/* ── Deuda hero cobros ── */
body.light .debt-hero{{
  background:linear-gradient(135deg,#E0D4FF 0%,#C8B8F0 100%);
  border-bottom:1px solid #A898D8}}
body.light .debt-hero-amt{{color:#6808A8}}
body.light .sec-link{{border-color:#B0A0D8;color:var(--t3)}}
body.light .debt-card{{background:#FFFFFF;border-color:#B0A0D8;box-shadow:0 4px 20px rgba(80,8,184,.1)}}
body.light .debt-card::before{{background:linear-gradient(90deg,transparent,var(--p),transparent)}}
body.light .debt-total{{color:var(--t1)}}
body.light .debt-stat{{background:rgba(80,8,184,.04)}}

/* ── Ficha panel lateral — tintado ── */
body.light .ficha-panel{{background:#F0E8FF;border-color:#A898D8}}
body.light .ficha-top{{background:linear-gradient(135deg,#C8B8F0,#DDD0FF)}}
body.light .ficha-hdr{{background:linear-gradient(135deg,#4208A0 0%,#7828D4 100%)}}
body.light .ficha-hdr-phone{{color:rgba(255,255,255,.8)}}
body.light .ficha-mini-hero{{
  background:linear-gradient(135deg,#4208A0 0%,#7828D4 100%);
  border-bottom-color:rgba(80,8,184,.5)}}
body.light .ficha-sec-div{{background:#A898D8}}

/* ── Texto ── */
body.light .num{{color:#1A0870}}
body.light .dev-name{{color:var(--t1)}}
body.light .ac-cph{{color:var(--t2)}}
body.light .cl-phone{{color:var(--t2)}}
body.light .ficha-hdr-phone{{color:rgba(255,255,255,.8)}}
body.light .ag-phone{{color:var(--t2)}}
body.light .ac-hero-total{{color:var(--t1)}}

/* ── Botón guardar nota ── */
body.light .sv-btn{{
  background:linear-gradient(135deg,var(--p),var(--p3));
  color:#FFFFFF;border:none;
  box-shadow:0 2px 12px rgba(80,8,184,.35)}}

/* ── Tracks progreso ── */
body.light .ac-prog-track{{background:rgba(80,8,184,.1)}}
body.light .debt-track{{background:rgba(80,8,184,.1)}}
body.light .cl-debt-bar{{background:rgba(80,8,184,.1)}}

/* ── Badge repeticiones + chips grupo ── */
body.light .num-cnt{{color:#5008B8;background:rgba(80,8,184,.1);border-color:rgba(80,8,184,.2)}}
body.light .gc-chip{{background:rgba(80,8,184,.05);border-color:rgba(80,8,184,.18)}}
body.light .gc-chip.gc-editing{{background:rgba(80,8,184,.1);border-color:rgba(80,8,184,.4)}}
body.light .gc-time{{color:#3A2080}}
body.light .gc-ok{{color:#007A50}}
body.light .gc-miss{{color:#6040A0}}
/* ── Historial cross-day modo claro ── */
body.light .cc-hist-trigger{{background:rgba(80,8,184,.07);border-color:rgba(80,8,184,.2)}}
body.light .cc-hist-trigger.open{{background:rgba(80,8,184,.12);border-color:rgba(80,8,184,.32)}}
body.light .cht-count{{color:#5008B8}}
body.light .cht-label{{color:rgba(50,10,120,.55)}}
body.light .cht-arrow{{color:rgba(50,10,120,.35)}}
body.light .cc-hist-panel{{background:rgba(240,235,255,.85);border-color:rgba(80,8,184,.14)}}
body.light .cc-hist-day-hdr{{background:rgba(80,8,184,.06)}}
body.light .cc-hist-day-name{{color:#5008B8}}
body.light .cc-hist-day-sub{{color:rgba(80,8,184,.35)}}
body.light .cc-hist-call+.cc-hist-call{{border-top-color:rgba(80,8,184,.05)}}
body.light .cc-hist-day-block+.cc-hist-day-block{{border-top-color:rgba(80,8,184,.1)}}
body.light .cc-hist-call-dot{{background:rgba(80,8,184,.18)}}
body.light .cc-hist-call-dot.ok{{background:#00A060;box-shadow:none}}
body.light .cc-hist-call-time{{color:#3A2080}}
body.light .cc-hist-call-dur{{color:#007A50}}
body.light .gc-edit-btn{{color:rgba(80,8,184,.4)}}
body.light .gc-dur-inp{{background:rgba(80,8,184,.1);border-bottom-color:#5008B8;color:#060120}}

/* ── Separadores ── */
body.light .cc{{border-bottom-color:#C0B0E0}}
body.light .cl-meta-row{{border-top-color:#C0B0E0}}
body.light .abl-summary{{background:rgba(80,8,184,.06);border-color:rgba(80,8,184,.12)}}
body.light .abl-month-line{{background:rgba(80,8,184,.18)}}
body.light .abl-month-name{{color:#5008B8}}
body.light .abl-month-amt{{background:rgba(0,160,100,.12)}}
body.light .abl-tl::before{{background:linear-gradient(to bottom,rgba(80,8,184,.4),rgba(80,8,184,.06))}}
body.light .abl-entry+.abl-entry{{border-top-color:rgba(80,8,184,.07)}}
body.light .abl-entry::before{{border-color:#E8E0FF;box-shadow:0 0 0 3px rgba(80,8,184,.12)}}
body.light .abl-entry-date{{color:rgba(80,8,184,.5)}}
body.light .abl-entry-accum{{color:rgba(80,8,184,.35)}}
body.light .abl-del-btn{{color:rgba(0,0,0,.18)}}
body.light .ac-bot{{border-top-color:#C0B0E0}}

/* ── Dispositivos ── */
body.light .add-dev-wrap{{background:rgba(80,8,184,.06);border-bottom-color:#B0A0D8}}

/* ── Recordatorios ── */
body.light .rem-wrap{{background:linear-gradient(155deg,#FFF2F0,#FFEEE8);border-color:rgba(200,80,60,.3)}}
body.light .rem-name{{color:var(--t1)}}
body.light .rem-btn-snooze{{border-color:#B0A0D8;color:var(--t2)}}

/* ── Agenda ── */
body.light .agenda-hero{{
  background:linear-gradient(135deg,#B8A8E0 0%,#CCC0F0 100%);
  border-bottom:2px solid #A898D8}}
body.light .agenda-title{{color:#FFFFFF;text-shadow:0 1px 4px rgba(0,0,0,.2)}}
body.light .agenda-card{{background:#FFFFFF;border-color:#B0A0D8;box-shadow:0 2px 12px rgba(80,8,184,.1)}}
body.light .agenda-card.overdue{{background:linear-gradient(155deg,#FFF0EE,#FFE0DC);border-color:rgba(220,60,80,.28);box-shadow:0 2px 12px rgba(220,60,80,.12)}}
body.light .agenda-card.today{{background:linear-gradient(155deg,#ECFBF5,#D8FAEC);border-color:rgba(0,200,128,.28);box-shadow:0 2px 12px rgba(0,180,100,.12)}}
body.light .agenda-card.soon{{background:linear-gradient(155deg,#FFFBE5,#FFF4C0);border-color:rgba(220,160,0,.26);box-shadow:0 2px 12px rgba(200,140,0,.1)}}
body.light .agenda-card.upcoming{{background:linear-gradient(155deg,#EEF4FF,#D8EAFF);border-color:rgba(60,120,255,.22);box-shadow:0 2px 12px rgba(60,120,255,.1)}}
body.light .ag-name{{color:var(--t1)}}
body.light .ag-amount{{color:var(--p)}}
body.light .ag-date{{color:var(--t2)}}
body.light .ag-note{{color:var(--t2)}}

/* ── DEUDAS — hero con gradiente intenso ── */
body.light .du-summary{{
  background:linear-gradient(135deg,#3A089A 0%,#5A10C0 45%,#7828D4 80%,#9040E0 100%);
  border-color:rgba(80,8,184,.55);
  box-shadow:0 10px 40px rgba(80,8,184,.45),
             inset 0 1px 0 rgba(255,255,255,.12)}}
body.light .du-sum-total.has-debt{{color:#FFD060;text-shadow:0 1px 8px rgba(0,0,0,.2)}}
body.light .du-sum-label{{color:rgba(255,255,255,.8)}}
body.light .du-sum-pct{{color:#78FFD0}}
body.light .du-sum-pct-lbl{{color:rgba(255,255,255,.6)}}
body.light .du-sum-bar-track{{background:rgba(255,255,255,.2)}}
body.light .du-sum-stats{{border-top-color:rgba(255,255,255,.18)}}
body.light .du-sum-stat{{border-right-color:rgba(255,255,255,.18)}}
body.light .du-sum-stat-val{{color:#FFFFFF;font-weight:800}}
body.light .du-sum-stat-lbl{{color:rgba(255,255,255,.72)}}
/* Deudas nav */
body.light .du-nav{{border-bottom-color:#A898D8}}
body.light .du-nav-inner{{background:#C8BAEE;border-color:#A898D8}}
body.light .du-nav-btn{{background:transparent;color:var(--t3);border:none}}
body.light .du-nav-btn.on{{
  background:linear-gradient(135deg,#3A089A,#7020CC);
  color:#fff;box-shadow:0 3px 16px rgba(80,8,184,.45)}}
/* Búsqueda deudas */
body.light .du-srch{{background:#F2ECFF;border-color:#B0A0D8;color:var(--t1)}}
body.light .du-srch:focus{{border-color:var(--p);box-shadow:0 0 0 3px rgba(80,8,184,.14)}}
/* Deudas cards */
body.light .du-card{{
  background:#FFFFFF;border-color:#B0A0D8;
  box-shadow:0 3px 18px rgba(80,8,184,.13),0 0 0 1px rgba(176,160,216,.22)}}
body.light .du-card.has-debt{{
  border-color:rgba(220,160,0,.45);
  border-left:4px solid #E8A000;
  box-shadow:0 3px 18px rgba(220,160,0,.12),0 0 0 1px rgba(220,160,0,.18)}}
body.light .du-card.saldado{{
  border-color:rgba(0,160,80,.35);
  border-left:4px solid #00B060;
  box-shadow:0 3px 18px rgba(0,160,80,.1),0 0 0 1px rgba(0,160,80,.15)}}
body.light .du-phone{{color:var(--t2)}}
body.light .du-pend.has-debt{{color:#6808A8}}
body.light .du-bar-track{{background:rgba(80,8,184,.1)}}
body.light .du-card-notes{{color:var(--t3)}}
/* Ficha panel deudas — tintada */
body.light .du-fp{{background:#EAE0FF}}
body.light .du-fp-hdr{{
  background:linear-gradient(135deg,#3A089A 0%,#7020CC 100%)}}
body.light .du-fp-hdr-phone{{color:rgba(255,255,255,.8)}}
body.light .du-fp-edit-btn{{background:linear-gradient(135deg,#2060D0 0%,#4A90F8 55%,#60A8FF 100%);box-shadow:0 4px 16px rgba(40,100,220,.4),0 0 0 1px rgba(80,150,255,.18),inset 0 1px 0 rgba(255,255,255,.25)}}
body.light .du-fp-del-btn{{background:rgba(220,60,80,.09);border-color:rgba(220,60,80,.24);color:#C84050}}
body.light .du-fp-del-btn.confirming{{background:rgba(220,60,80,.18);border-color:rgba(220,60,80,.48);color:#C83040;box-shadow:0 2px 10px rgba(220,60,80,.28)}}
/* ── Confirmación eliminar — modo claro ── */
body.light #del-confirm-sheet{{background:linear-gradient(175deg,#F8F0FF,#EEE6FF);border-top-color:rgba(220,60,80,.18)}}
body.light .dc-drag{{background:rgba(0,0,0,.12)}}
body.light .dc-ico-wrap{{background:rgba(220,60,80,.08);border-color:rgba(220,60,80,.18)}}
body.light .dc-title{{color:#060120}}
body.light .dc-sub{{color:rgba(0,0,0,.38)}}
body.light .dc-btn-cancel{{border-color:rgba(80,8,184,.22);background:rgba(80,8,184,.06);color:#5008B8}}
/* Hero ficha deudas — lavanda profunda con texto blanco */
body.light .du-fp-hero{{
  background:linear-gradient(175deg,#3A089A 0%,#5A10C0 50%,#7020CC 100%);
  border-bottom-color:rgba(80,8,184,.45)}}
body.light .du-fp-pend.has-debt{{color:#FFD060;text-shadow:0 1px 8px rgba(0,0,0,.2)}}
body.light .du-fp-debt-num{{color:rgba(255,255,255,.88)}}
body.light .du-fp-bar-track{{background:rgba(255,255,255,.22)}}
/* Próximo pago cards */
body.light .du-fp-next-card.upcoming{{background:linear-gradient(160deg,#EEF4FF,#D8EAFF);border-color:rgba(60,120,255,.24)}}
body.light .du-fp-next-card.soon{{background:linear-gradient(160deg,#FFFBE5,#FFF4C0);border-color:rgba(220,160,0,.24)}}
body.light .du-fp-next-card.today{{background:linear-gradient(160deg,#ECFBF5,#D8FAEC);border-color:rgba(0,200,128,.28)}}
body.light .du-fp-next-card.overdue{{background:linear-gradient(160deg,#FFF0EE,#FFE0DC);border-color:rgba(220,60,80,.28)}}
body.light .du-fp-next-amt{{color:var(--p)}}
body.light .du-fp-next-date{{color:var(--t2)}}
body.light .du-fp-sched-btn{{background:#E8E0FF;color:var(--t2);border-color:#B0A0D8}}
body.light .du-fp-notes{{background:#E8E0FF;border-color:#B0A0D8}}
/* Agenda deudas */
body.light .du-ag-grp-hdr{{border-bottom-color:#B0A0D8}}
body.light .du-ag-item{{background:#FFFFFF;border-color:#B0A0D8;box-shadow:0 1px 10px rgba(80,8,184,.08)}}
body.light .du-ag-phone{{color:var(--t2)}}
body.light .du-ag-name{{color:var(--t1)}}
body.light .du-ag-date{{color:var(--t2)}}
body.light .du-ag-amt{{color:var(--p)}}
/* Próximo pago fichas */
body.light .fp-card.fp-upcoming{{background:linear-gradient(160deg,#EEF4FF,#D8EAFF);border-color:rgba(60,120,255,.24)}}
body.light .fp-card.fp-soon{{background:linear-gradient(160deg,#FFFBE5,#FFF4C0);border-color:rgba(220,160,0,.24)}}
body.light .fp-card.fp-today{{background:linear-gradient(160deg,#ECFBF5,#D8FAEC);border-color:rgba(0,200,128,.28)}}
body.light .fp-card.fp-overdue{{background:linear-gradient(160deg,#FFF0EE,#FFE0DC);border-color:rgba(220,60,80,.28)}}
body.light .fp-date-txt{{color:var(--t1)}}
body.light .fp-amount-txt{{color:var(--p)}}

/* ════════════════════════════════════════════
   MODO CLARO — refinamiento profundo
   ════════════════════════════════════════════ */

/* ── Fondo body — gradiente richer ── */
body.light{{
  background:linear-gradient(160deg,#DDD0FF 0%,#D8CBFF 40%,#CBBEF2 100%)
}}

/* ── Scrollbar ── */
body.light ::-webkit-scrollbar{{width:5px;height:5px}}
body.light ::-webkit-scrollbar-track{{background:rgba(80,8,184,.05);border-radius:6px}}
body.light ::-webkit-scrollbar-thumb{{background:rgba(80,8,184,.22);border-radius:6px}}
body.light ::-webkit-scrollbar-thumb:hover{{background:rgba(80,8,184,.38)}}
body.light{{scrollbar-width:thin;scrollbar-color:rgba(80,8,184,.22) rgba(80,8,184,.05)}}

/* ── Selección de texto ── */
body.light ::selection{{background:rgba(80,8,184,.18);color:#38049A}}

/* ── Call cards — glassmorphism refinado ── */
body.light .call-card{{
  background:linear-gradient(160deg,#FFFFFF 0%,#FAF7FF 60%,#F4EEFF 100%);
  border-color:#C4B8E4;
  border-left:3px solid rgba(80,8,184,.65);
  box-shadow:0 2px 16px rgba(80,8,184,.1),
             0 0 0 1px rgba(196,184,228,.3),
             inset 0 1px 0 rgba(255,255,255,.95)
}}
body.light .call-card:active{{
  border-left-color:var(--p);
  box-shadow:0 1px 8px rgba(80,8,184,.2),0 0 0 1px rgba(80,8,184,.18)
}}

/* ── Número de teléfono — índigo vivido ── */
body.light .num{{
  color:#3804A4;letter-spacing:.01em
}}

/* ── Hora en llamada ── */
body.light .cc-time{{color:var(--t3);font-weight:600}}

/* ── Duración — verde esmeralda ── */
body.light .dur-ok{{
  color:#006A38;background:rgba(0,160,70,.1);
  border:1px solid rgba(0,160,70,.22);border-radius:8px
}}

/* ── Device badge — morado claro ── */
body.light .dev-badge{{
  color:#5008B8;background:rgba(80,8,184,.09);
  border:1px solid rgba(80,8,184,.18);border-radius:7px
}}

/* ── Repetition badge ── */
body.light .num-cnt{{
  color:#5008B8;background:rgba(80,8,184,.09);border-color:rgba(80,8,184,.18)
}}

/* ── Note text en cards ── */
body.light .gc-time{{color:#2A1870}}
body.light .gc-ok{{color:#006A38}}
body.light .gc-miss{{color:#5008B8}}

/* ── Botón CSV Export — esmeralda ── */
body.light .exp-btn{{
  background:linear-gradient(135deg,#006A38 0%,#009A56 100%);
  box-shadow:0 2px 14px rgba(0,160,70,.28),inset 0 1px 0 rgba(255,255,255,.18)
}}
body.light .exp-btn:hover{{
  box-shadow:0 4px 22px rgba(0,160,70,.45),inset 0 1px 0 rgba(255,255,255,.18)
}}

/* ── Cobros export btn ── */
body.light .ac-exp-btn{{
  background:rgba(0,160,70,.1);border-color:rgba(0,160,70,.24);color:#006A38
}}
body.light .ac-exp-btn:active{{background:rgba(0,160,70,.18)}}

/* ── Live badge "En vivo" ── */
body.light .live-badge{{color:#006A38;font-weight:700}}
body.light .live-dot{{
  background:#00B05A;
  box-shadow:0 0 0 2px rgba(0,176,90,.2),0 0 8px rgba(0,176,90,.4)
}}

/* ── HOY en vivo (dentro del hero morado) ── */
body.light .hoy-live{{
  color:rgba(255,255,255,.88);background:rgba(0,0,0,.14);
  border-radius:20px;padding:3px 10px
}}
body.light .hoy-dot{{background:#78FFD0;box-shadow:0 0 8px rgba(100,255,170,.8)}}

/* ── HOY stat — override inline color ── */
body.light #st-hoy{{
  color:#FFFFFF!important;-webkit-text-fill-color:#FFFFFF!important
}}
body.light .hoy-num{{color:#FFFFFF}}
body.light .hoy-label{{color:rgba(255,255,255,.9)}}
body.light .hoy-sub{{color:rgba(255,255,255,.65)}}

/* ── Estado conexión WS ── */
body.light #ws-status{{
  background:#00B05A!important;
  box-shadow:0 0 8px rgba(0,180,90,.55)!important
}}

/* ── Day headers — elementos sin override ── */
body.light .dh-count-big{{color:#FFFFFF;text-shadow:0 1px 4px rgba(0,0,0,.18)}}
body.light .g-today .dh-count-big{{color:#FFFFFF}}
body.light .g-ayer .dh-count-big{{color:#FFFFFF}}
body.light .day-group:not(.g-today):not(.g-ayer) .dh-count-big{{color:#FFFFFF}}
body.light .g-today .dh-label{{
  background:rgba(255,255,255,.22);color:#FFFFFF;
  border-color:rgba(255,255,255,.4)
}}
body.light .g-ayer .dh-label{{
  background:rgba(255,255,255,.18);color:#FFFFFF;
  border-color:rgba(255,255,255,.32)
}}
body.light .dh-dot.dot-calls{{background:rgba(255,255,255,.7)}}
body.light .dh-year{{color:rgba(255,255,255,.55)}}

/* ── Cabecera — refinamiento ── */
body.light .hdr{{
  background:linear-gradient(180deg,#FFFFFF 0%,#F9F4FF 100%);
  border-bottom:1.5px solid rgba(176,160,224,.7);
  box-shadow:0 4px 32px rgba(80,8,184,.14),
             0 1px 0 rgba(176,160,224,.5)
}}

/* ── Tabs — refinamiento ── */
body.light .tab{{
  background:rgba(255,255,255,.15);color:var(--t3);
  border-color:transparent
}}
body.light .tab:hover{{
  background:rgba(255,255,255,.5);color:var(--p);
  box-shadow:0 2px 10px rgba(80,8,184,.08)
}}
body.light .tab.on{{
  background:linear-gradient(180deg,#FFFFFF 0%,#FAF5FF 100%);
  color:var(--p);border-color:#B0A0D8;
  box-shadow:inset 0 -3px 0 var(--p),0 2px 12px rgba(80,8,184,.1)
}}

/* ── Sección contenedor — glass ── */
body.light .sect{{
  background:linear-gradient(180deg,rgba(236,228,255,.92) 0%,rgba(224,216,255,.95) 100%);
  border-color:#B0A0D8;
  box-shadow:0 4px 28px rgba(80,8,184,.1),
             0 0 0 1px rgba(176,160,224,.2)
}}

/* ── Búsqueda ── */
body.light .srch input{{
  background:rgba(255,255,255,.85);border-color:#C0B0E0;color:var(--t1);
  box-shadow:0 1px 6px rgba(80,8,184,.07),inset 0 1px 2px rgba(80,8,184,.04)
}}
body.light .srch input:focus{{
  background:#FFFFFF;border-color:var(--p);
  box-shadow:0 0 0 3px rgba(80,8,184,.13),0 1px 6px rgba(80,8,184,.08)
}}

/* ── Inputs — glass refinado ── */
body.light .ac-inp,
body.light .note-inp,
body.light .abono-amt-inp,
body.light .abono-note-inp,
body.light .ac-srch,
body.light .notes-ta,
body.light .debt-quick-inp,
body.light .du-srch{{
  background:rgba(255,255,255,.8);
  box-shadow:inset 0 1px 3px rgba(80,8,184,.06)
}}

/* ── Modales bottom-sheet — glass mejorado ── */
body.light .csv-modal,
body.light .sch-modal,
body.light .cl-modal,
body.light .ac-modal,
body.light .modal-box{{
  background:linear-gradient(180deg,#FEFCFF 0%,#F7F0FF 100%);
  border-color:#C0B2E8;
  box-shadow:0 -16px 60px rgba(80,8,184,.18),
             0 0 0 1px rgba(192,178,232,.4)
}}

/* ── Cobros hero ── */
body.light .ac-hero{{
  background:linear-gradient(135deg,#E8DCFF 0%,#D4C4F8 100%);
  border-bottom:1px solid #B0A0D8
}}

/* ── Deudas summary hero ── */
body.light .du-summary{{
  background:linear-gradient(135deg,#2E0680 0%,#4A0EA8 40%,#6B20C0 75%,#8438D8 100%);
  box-shadow:0 12px 48px rgba(80,8,184,.5),
             0 2px 0 rgba(120,40,210,.4),
             inset 0 1px 0 rgba(255,255,255,.14)
}}

/* ── Deuda card estado ── */
body.light .debt-stat-num.paid{{color:#007040}}
body.light .debt-stat-num.remain{{color:#C03040}}
body.light .debt-stat-num.pct{{color:var(--p)}}

/* ── Ver más ── */
body.light .ver-mas-btn{{
  background:rgba(255,255,255,.65);color:var(--t2);border-color:#C0B0E0;
  box-shadow:0 1px 6px rgba(80,8,184,.08)
}}
body.light .ver-mas-btn:active{{background:rgba(255,255,255,.9)}}

/* ── Month header ── */
body.light .month-hdr{{
  background:linear-gradient(135deg,#EDE5FF 0%,#E0D4FF 100%);
  border-color:#B4A4DC;
  box-shadow:0 3px 18px rgba(80,8,184,.1)
}}

/* ── Agenda cards — estado vivido ── */
body.light .agenda-card{{
  background:#FFFFFF;border-color:#C0B0E0;
  box-shadow:0 2px 14px rgba(80,8,184,.1),0 0 0 1px rgba(192,176,224,.2)
}}
body.light .agenda-card.overdue{{
  background:linear-gradient(155deg,#FFF2F0,#FFE4DF);
  border-color:rgba(220,60,70,.3);
  box-shadow:0 2px 14px rgba(220,60,70,.12)
}}
body.light .agenda-card.today{{
  background:linear-gradient(155deg,#EDFBF4,#D4F7E8);
  border-color:rgba(0,180,100,.3);
  box-shadow:0 2px 14px rgba(0,180,100,.12)
}}
body.light .agenda-card.soon{{
  background:linear-gradient(155deg,#FFFCDE,#FFF6B0);
  border-color:rgba(200,150,0,.28);
  box-shadow:0 2px 14px rgba(200,140,0,.1)
}}

/* ── Agenda deudas group headers ── */
body.light .du-ag-grp-hdr{{
  color:var(--t2);letter-spacing:.08em
}}
body.light .du-ag-item{{
  background:#FFFFFF;border-color:#C0B0E0;
  box-shadow:0 1px 10px rgba(80,8,184,.08),0 0 0 1px rgba(192,176,224,.18)
}}

/* ── Ficha panel lateral — más profundidad ── */
body.light .ficha-panel{{
  background:linear-gradient(180deg,#F2ECFF 0%,#EDE4FF 100%);
  border-color:#A898D8;
  box-shadow:-8px 0 40px rgba(80,8,184,.18)
}}

/* ── Du ficha panel ── */
body.light .du-fp{{
  background:linear-gradient(180deg,#EDE5FF 0%,#E6DCFF 100%);
  box-shadow:-8px 0 40px rgba(80,8,184,.18)
}}

/* ── HOY live wrapper stat-card ── */
body.light .hoy-border-wrap .stat-card{{
  background:linear-gradient(135deg,#2E0680 0%,#4A0EA8 40%,#6B20C0 75%,#8438D8 100%)!important
}}

/* ── Stat cards HOY —texto ── */
body.light .hoy-border-wrap .stat-lbl{{color:rgba(255,255,255,.8)!important}}
body.light .hoy-border-wrap .stat-num{{
  color:#FFFFFF!important;-webkit-text-fill-color:#FFFFFF!important
}}

/* ════════════════════════════════════════════
   MODO CLARO — deudas & agenda refinamiento máximo
   ════════════════════════════════════════════ */

/* ── FAB button ── */
body.light .du-fab{{
  background:linear-gradient(135deg,#2E0680,#5A10C0);
  box-shadow:0 6px 28px rgba(80,8,184,.4),0 0 0 1px rgba(80,8,184,.18)}}

/* ── Cards: saldado y next badges legibles ── */
body.light .du-pend.saldado{{color:#006A30}}
body.light .du-next-badge{{color:var(--p);border-color:rgba(80,8,184,.25);background:rgba(80,8,184,.07)}}
body.light .du-next-badge.overdue{{color:#A02030;background:rgba(200,50,70,.09);border-color:rgba(200,50,70,.22)}}
body.light .du-next-badge.today{{color:#006A30;background:rgba(0,160,80,.09);border-color:rgba(0,160,80,.22)}}
body.light .du-next-badge.soon{{color:#704500;background:rgba(160,110,0,.09);border-color:rgba(160,110,0,.2)}}

/* ── Ficha panel: área de contenido más legible ── */
body.light .du-fp-body{{background:rgba(255,255,255,.22)}}
body.light .du-fp-sec-lbl{{color:rgba(60,8,160,.42);font-weight:800}}
body.light .du-fp-sec-div{{background:rgba(80,8,184,.1)}}
body.light .du-fp-notes{{background:#FFFFFF;border-color:#C0B2E8;color:var(--t2);
  box-shadow:0 1px 6px rgba(80,8,184,.06)}}
body.light .du-fp-pend.saldado{{color:#006A30;font-size:34px}}
body.light .du-fp-sched-btn{{background:rgba(80,8,184,.07);border-color:rgba(80,8,184,.2);
  color:var(--p);box-shadow:none}}

/* ── Ficha: botones editar/eliminar en próximo pago ── */
body.light .du-fp-next-edit{{background:rgba(40,100,220,.09);border-color:rgba(40,100,220,.22);color:#1840A0}}
body.light .du-fp-next-del{{background:rgba(200,50,70,.09);border-color:rgba(200,50,70,.22);color:#A02030}}

/* ── Historial abonos: verde oscuro + elementos visibles ── */
body.light .abl-entry-amt{{color:#006A30;text-shadow:none}}
body.light .abl-sum-total{{color:#006A30}}
body.light .abl-month-amt{{color:#006A30;background:rgba(0,160,80,.1)}}
body.light .abl-entry-no-note{{color:rgba(80,8,184,.3);font-style:italic}}
body.light .abl-entry::before{{background:var(--p);border-color:#EDE5FF;
  box-shadow:0 0 0 3px rgba(80,8,184,.12)}}
body.light .abl-del-btn{{color:rgba(80,8,184,.18)}}
body.light .abl-del-btn:active{{color:#A02030;background:rgba(200,50,70,.1)}}
body.light .abono-add-btn{{background:linear-gradient(135deg,#2E0680,#5A10C0);
  box-shadow:0 2px 10px rgba(80,8,184,.3)}}

/* ── Agenda: color urgencia restaurado en headers ── */
body.light .du-ag-grp-hdr.overdue{{color:#B02030}}
body.light .du-ag-grp-hdr.today{{color:#006A30}}
body.light .du-ag-grp-hdr.soon{{color:#7A5000}}
body.light .du-ag-grp-hdr.upcoming{{color:#1840A0}}
body.light .du-ag-grp-hdr.overdue .ag-em{{filter:drop-shadow(0 0 5px rgba(180,32,48,.5))}}
body.light .du-ag-grp-hdr.today .ag-em{{filter:drop-shadow(0 0 5px rgba(0,160,80,.5))}}
body.light .du-ag-grp-hdr.soon .ag-em{{filter:drop-shadow(0 0 5px rgba(180,130,0,.5))}}
body.light .du-ag-grp-hdr.upcoming .ag-em{{filter:drop-shadow(0 0 5px rgba(40,100,200,.4))}}

/* ── Agenda: badge conteo y suma coloreados ── */
body.light .du-ag-grp-hdr-cnt{{background:rgba(80,8,184,.1);color:var(--t2)}}
body.light .du-ag-grp-hdr.overdue .du-ag-grp-hdr-sum{{color:#A02030}}
body.light .du-ag-grp-hdr.today .du-ag-grp-hdr-sum{{color:#006530}}
body.light .du-ag-grp-hdr.soon .du-ag-grp-hdr-sum{{color:#7A5000}}
body.light .du-ag-grp-hdr.upcoming .du-ag-grp-hdr-sum{{color:#1840A0}}

/* ── Agenda items: fondos tintados por urgencia ── */
body.light .du-ag-item.overdue{{
  background:linear-gradient(155deg,#FFF2F0,#FFE8E4);
  border-color:rgba(180,40,60,.28);border-left:3px solid #C03040;
  box-shadow:0 2px 12px rgba(180,40,60,.1)}}
body.light .du-ag-item.today{{
  background:linear-gradient(155deg,#EDFBF4,#D4F7E8);
  border-color:rgba(0,150,80,.28);border-left:3px solid #00904A;
  box-shadow:0 2px 12px rgba(0,150,80,.1)}}
body.light .du-ag-item.soon{{
  background:linear-gradient(155deg,#FFFCDE,#FFF0A0);
  border-color:rgba(160,120,0,.26);border-left:3px solid #A07800;
  box-shadow:0 2px 12px rgba(160,120,0,.1)}}

/* ── Agenda: banner resumen ── */
body.light .du-ag-banner{{
  background:linear-gradient(155deg,#FFFFFF,#F5EEFF);
  border-color:#C0B0E0;
  box-shadow:0 2px 16px rgba(80,8,184,.1),0 0 0 1px rgba(192,176,224,.2)}}
body.light .du-ag-banner-total{{color:var(--p)}}
body.light .du-ag-banner-lbl{{color:rgba(80,8,184,.4)}}
body.light .du-ag-banner-num{{color:var(--t1)}}
body.light .du-ag-banner-num-lbl{{color:rgba(80,8,184,.35)}}

/* ── Agenda: pills de días ── */
body.light .du-ag-days.overdue{{background:rgba(180,40,60,.1);color:#901828;border-color:rgba(180,40,60,.22)}}
body.light .du-ag-days.today{{background:rgba(0,150,80,.1);color:#005E30;border-color:rgba(0,150,80,.22)}}
body.light .du-ag-days.soon{{background:rgba(160,120,0,.1);color:#644800;border-color:rgba(160,120,0,.2)}}
body.light .du-ag-days.upcoming{{background:rgba(30,90,180,.08);color:#1038A0;border-color:rgba(30,90,180,.18)}}

/* ═══════════════════════════════════════════════════════
   NEURAL ADMIN — PREMIUM UI v3  (12/2026)
   Glassmorphism · Deep-space dark · Neon glow
   ═══════════════════════════════════════════════════════ */

/* ── Deep-space body background ── */
body:not(.light){{
  background:
    radial-gradient(ellipse 80% 50% at 12% -8%,rgba(90,25,210,.22) 0%,transparent 50%),
    radial-gradient(ellipse 60% 40% at 88% 108%,rgba(50,12,155,.18) 0%,transparent 50%),
    linear-gradient(170deg,#030112 0%,#06041A 55%,#050218 100%)
}}

/* ── HEADER ── glassmorphism + aurora line ── */
.hdr{{
  background:linear-gradient(160deg,rgba(16,6,44,.98) 0%,rgba(10,4,30,.99) 55%,rgba(8,3,22,1) 100%);
  border-bottom:1px solid rgba(144,64,240,.18);
  backdrop-filter:blur(20px) saturate(1.3);
  -webkit-backdrop-filter:blur(20px) saturate(1.3);
  box-shadow:0 2px 36px rgba(0,0,0,.85),inset 0 1px 0 rgba(255,255,255,.04);
  position:relative
}}
.hdr::after{{
  content:'';position:absolute;bottom:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent 5%,rgba(144,64,240,.5) 25%,rgba(200,120,255,.9) 50%,rgba(144,64,240,.5) 75%,transparent 95%);
  pointer-events:none
}}
.hdr h1{{
  font-size:18px;font-weight:900;letter-spacing:-.025em;
  background:linear-gradient(100deg,#F0B0FF 0%,#C070FF 42%,#9040F0 78%,#6818D0 100%);
  -webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text
}}
.hdr p{{font-size:11px;color:rgba(144,112,180,.65);margin-top:1px;letter-spacing:.01em}}
.hdr .ico{{font-size:26px;filter:drop-shadow(0 0 12px rgba(176,96,255,.65))}}

/* ── Badge ── neon pill ── */
.badge{{
  background:linear-gradient(135deg,rgba(72,18,152,.88) 0%,rgba(100,28,186,.92) 100%);
  border:1px solid rgba(176,96,255,.55);border-radius:20px;
  padding:5px 14px;font-size:12px;font-weight:800;color:#D492FF;
  box-shadow:0 0 16px rgba(144,64,240,.38),0 0 0 1px rgba(176,96,255,.1),
             inset 0 1px 0 rgba(255,255,255,.12)
}}

/* ── TABS ── premium floating pills ── */
.tabs{{
  display:flex;padding:14px 16px 0;gap:5px;overflow-x:auto;
  scrollbar-width:none;-webkit-overflow-scrolling:touch;position:relative
}}
.tabs::-webkit-scrollbar{{display:none}}
.tabs::after{{
  content:'';position:absolute;bottom:0;left:0;right:0;height:1px;
  background:linear-gradient(90deg,transparent,rgba(144,64,240,.22) 20%,rgba(176,96,255,.45) 50%,rgba(144,64,240,.22) 80%,transparent)
}}
.tab{{
  padding:10px 18px;border-radius:12px 12px 0 0;font-size:13px;font-weight:700;
  cursor:pointer;text-decoration:none;color:rgba(140,112,185,.65);
  background:rgba(12,6,30,.8);transition:all .22s cubic-bezier(.4,0,.2,1);
  white-space:nowrap;border:1px solid rgba(144,64,240,.12);border-bottom:none;
  position:relative;display:inline-flex;align-items:center;gap:5px;
  backdrop-filter:blur(8px);-webkit-backdrop-filter:blur(8px)
}}
.tab:hover{{
  color:rgba(200,155,255,.82);background:rgba(20,10,52,.85);
  border-color:rgba(144,64,240,.24)
}}
.tab.on{{
  background:linear-gradient(175deg,rgba(22,10,58,.99) 0%,rgba(14,7,42,1) 100%);
  color:#D090FF;border-color:rgba(144,64,240,.5);
  box-shadow:0 -4px 18px rgba(144,64,240,.2),inset 0 1px 0 rgba(255,255,255,.07)
}}
.tab.on::before{{
  content:'';position:absolute;top:0;left:12%;right:12%;height:2px;
  background:linear-gradient(90deg,transparent,rgba(200,120,255,.75) 50%,transparent);
  border-radius:0 0 3px 3px
}}
.tab.on .ti{{filter:drop-shadow(0 0 10px rgba(200,128,255,.85));transform:scale(1.2)}}

/* ── SECTION containers ── */
.sect{{
  background:linear-gradient(165deg,rgba(12,6,36,.97) 0%,rgba(8,4,24,.98) 55%,rgba(6,3,18,.99) 100%);
  border:1px solid rgba(144,64,240,.16);border-top:none;
  border-radius:0 12px 12px 12px;margin:0 16px;padding:0 0 60px;
  box-shadow:0 14px 54px rgba(0,0,0,.7),inset 0 -1px 0 rgba(144,64,240,.06)
}}

/* ── SEARCH input ── */
.srch input{{
  background:rgba(10,5,26,.88);border:1px solid rgba(144,64,240,.2);
  border-radius:14px;color:var(--t1);font-size:14px;padding:12px 16px;outline:none;
  transition:all .2s;box-shadow:inset 0 1px 3px rgba(0,0,0,.4)
}}
.srch input:focus{{
  border-color:rgba(176,96,255,.5);background:rgba(14,8,36,.92);
  box-shadow:0 0 0 3px rgba(144,64,240,.13),inset 0 1px 2px rgba(0,0,0,.2)
}}

/* ── CALL CARDS ── glass effect ── */
.call-card{{
  background:linear-gradient(160deg,rgba(14,7,38,.93) 0%,rgba(9,4,22,.97) 100%);
  border:1px solid rgba(28,14,52,.72);border-left:2px solid rgba(144,64,240,.5);
  border-radius:16px;padding:14px 16px;margin-bottom:9px;
  transition:all .18s cubic-bezier(.4,0,.2,1);
  box-shadow:0 2px 10px rgba(0,0,0,.35)
}}
.call-card:active{{transform:scale(.995);border-left-color:var(--p);box-shadow:0 0 14px rgba(144,64,240,.2)}}

/* ── DAY GROUPS ── */
.day-group{{border:1px solid rgba(28,14,52,.65);border-radius:18px;overflow:hidden;transition:.2s}}
.day-group.g-today{{border-color:rgba(144,64,240,.42);box-shadow:0 0 0 1px rgba(144,64,240,.06)}}
.day-group.g-ayer{{border-color:rgba(70,120,220,.2)}}
.g-today .day-hdr{{background:linear-gradient(145deg,rgba(90,35,185,.32) 0%,rgba(50,20,110,.22) 40%,rgba(10,5,30,.96) 100%)}}
.g-ayer .day-hdr{{background:linear-gradient(145deg,rgba(28,65,148,.22) 0%,rgba(16,38,92,.14) 40%,rgba(8,5,24,.96) 100%)}}
.day-group:not(.g-today):not(.g-ayer) .day-hdr{{background:linear-gradient(145deg,rgba(16,9,40,.65) 0%,rgba(8,4,20,.97) 100%)}}

/* ── MONTH HEADERS ── elevated ── */
.month-hdr{{
  background:linear-gradient(135deg,rgba(22,10,58,.99) 0%,rgba(14,5,38,.99) 55%,rgba(8,3,20,1) 100%);
  border:1px solid rgba(144,64,240,.38);border-radius:20px;
  box-shadow:0 4px 26px rgba(0,0,0,.58)
}}
.month-group.open .month-hdr{{
  border-radius:20px 20px 0 0;border-bottom-color:rgba(144,64,240,.14);
  box-shadow:0 8px 32px rgba(90,15,210,.38)
}}

/* ── DEVICE CARDS ── */
.dv-card{{
  background:linear-gradient(145deg,rgba(14,8,42,.97) 0%,rgba(8,4,22,.99) 100%);
  border:1px solid rgba(144,64,240,.2);border-radius:20px;overflow:hidden;
  transition:all .22s;box-shadow:0 4px 22px rgba(0,0,0,.48)
}}
.dv-card:hover{{border-color:rgba(176,96,255,.35);box-shadow:0 6px 30px rgba(0,0,0,.58),0 0 0 1px rgba(144,64,240,.1)}}

/* ── ACCOUNTING cards ── */
.ac-hero{{
  background:linear-gradient(175deg,rgba(12,6,32,.99) 0%,rgba(7,3,18,1) 100%);
  border-bottom:1px solid rgba(144,64,240,.18);position:relative;overflow:hidden
}}
.ac-card{{
  background:linear-gradient(160deg,rgba(14,7,38,.9) 0%,rgba(9,4,22,.95) 100%);
  border:1px solid rgba(28,14,52,.72);border-left:3px solid rgba(28,14,52,.45);
  border-radius:16px;padding:14px 16px;margin-bottom:10px;box-shadow:0 2px 12px rgba(0,0,0,.32)
}}
.ac-card.pend{{border-left-color:rgba(220,160,0,.65)}}
.ac-card.paid{{border-left-color:rgba(0,200,128,.65)}}

/* ── SCROLLBAR — slim neon ── */
:not(body.light) ::-webkit-scrollbar{{width:4px;height:4px}}
:not(body.light) ::-webkit-scrollbar-track{{background:rgba(0,0,0,.18);border-radius:4px}}
:not(body.light) ::-webkit-scrollbar-thumb{{background:rgba(144,64,240,.4);border-radius:4px}}
:not(body.light) ::-webkit-scrollbar-thumb:hover{{background:rgba(176,96,255,.6)}}

/* ── LOGOUT link ── */
.logout{{
  font-size:12px;color:rgba(130,100,170,.6);text-decoration:none;padding:7px 11px;
  border-radius:9px;transition:.2s;border:1px solid transparent;flex-shrink:0;font-weight:600
}}
.logout:hover{{color:#C880FF;border-color:rgba(144,64,240,.32);background:rgba(144,64,240,.1)}}

/* ── WS status dot ── */
#ws-status{{transition:background .4s,box-shadow .4s}}

/* ── Debt hero dark ── */
.debt-hero{{
  background:linear-gradient(175deg,rgba(12,6,32,.98) 0%,rgba(7,3,18,1) 100%);
  border-bottom:1px solid rgba(144,64,240,.16)
}}

/* ── Chart box ── subtle upgrade ── */
.chart-box{{
  background:linear-gradient(165deg,rgba(14,8,40,.97) 0%,rgba(8,5,22,.98) 55%,rgba(10,5,24,.97) 100%);
  border:1px solid rgba(144,64,240,.2);border-radius:22px;padding:28px 28px 24px;
  position:relative;overflow:hidden;
  box-shadow:0 14px 60px rgba(0,0,0,.58),inset 0 1px 0 rgba(176,96,255,.1)
}}

/* ── Stat cards (gráfica) ── */
.stat-card{{
  background:rgba(12,6,34,.88);border:1px solid rgba(144,64,240,.2);border-radius:14px;
  padding:16px 18px;flex:1;min-width:110px;text-align:center;position:relative;overflow:hidden;
  box-shadow:0 4px 18px rgba(0,0,0,.4)
}}

/* ── HOY hero ── */
.hoy-hero{{
  background:linear-gradient(165deg,rgba(18,8,48,.98) 0%,rgba(10,4,28,.99) 100%);
  border:1px solid rgba(144,64,240,.38);border-radius:20px;
  padding:24px 20px 20px;text-align:center;margin-bottom:16px;position:relative;overflow:hidden;
  box-shadow:0 10px 40px rgba(144,64,240,.22)
}}

/* ════════════════════════════════════════
   ANTENA — signal broadcasting rings
   ════════════════════════════════════════ */
.ico-wrap{{
  position:relative;display:flex;align-items:center;justify-content:center;
  width:52px;height:52px;flex-shrink:0
}}
/* Anillos de señal */
.sig-ring{{
  position:absolute;top:50%;left:50%;
  margin:-18px 0 0 -18px;
  width:36px;height:36px;border-radius:50%;
  border:1.5px solid rgba(176,96,255,.6);
  animation:sigExpand 2.8s ease-out infinite;pointer-events:none
}}
.sig-r1{{animation-delay:0s}}
.sig-r2{{animation-delay:.93s}}
.sig-r3{{animation-delay:1.87s}}
@keyframes sigExpand{{
  0%{{
    transform:scale(.85);opacity:.75;
    border-color:rgba(176,96,255,.65)
  }}
  70%{{border-color:rgba(144,64,240,.2)}}
  100%{{
    transform:scale(2.8);opacity:0;
    border-color:rgba(144,64,240,0)
  }}
}}
/* Pulso de la antena */
@keyframes antennaPulse{{
  0%,100%{{
    filter:drop-shadow(0 0 8px rgba(176,96,255,.55)) drop-shadow(0 0 2px rgba(220,160,255,.3));
    transform:scale(1)
  }}
  45%{{
    filter:drop-shadow(0 0 22px rgba(220,140,255,1)) drop-shadow(0 0 8px rgba(176,96,255,.6));
    transform:scale(1.12) rotate(-4deg)
  }}
  55%{{
    filter:drop-shadow(0 0 18px rgba(200,120,255,.9));
    transform:scale(1.1) rotate(-4deg)
  }}
}}
.hdr .ico{{
  font-size:28px;position:relative;z-index:2;
  animation:antennaPulse 3.2s ease-in-out infinite;
  display:flex;align-items:center;justify-content:center
}}

/* ════════════════════════════════════════
   AUTOCALL — shimmer sweep continuo
   ════════════════════════════════════════ */
@keyframes autoCallShimmer{{
  0%{{background-position:200% center}}
  100%{{background-position:-200% center}}
}}
/* Animación sólo en modo oscuro */
body:not(.light) .hdr h1{{
  font-size:18px;font-weight:900;letter-spacing:-.025em;
  background:linear-gradient(90deg,
    #4A10A0 0%,#8030E0 10%,#C070FF 22%,
    #ECC0FF 32%,#FFFFFF 40%,#F4D8FF 46%,
    #C870FF 56%,#9040F0 70%,#4A10A0 100%);
  background-size:300% auto;
  -webkit-background-clip:text;-webkit-text-fill-color:transparent;background-clip:text;
  animation:autoCallShimmer 5.5s linear infinite
}}
/* Brillo en hover / touch */
body:not(.light) .hdr h1:hover{{
  animation-duration:2s
}}

/* ══════════════════════════════════════════════
   1. TAB TRANSITION — fade + slide up
   ══════════════════════════════════════════════ */
@keyframes tabFadeIn{{
  from{{opacity:0;transform:translateY(10px)}}
  to{{opacity:1;transform:translateY(0)}}
}}
.sect{{position:relative}}
.sect.tab-entering{{
  animation:tabFadeIn .22s cubic-bezier(.4,0,.2,1) both
}}

/* ══════════════════════════════════════════════
   4. DEVICE STATUS — glow pulsante
   ══════════════════════════════════════════════ */
@keyframes glowGreen{{
  0%,100%{{box-shadow:0 0 0 0 rgba(0,200,128,0);background:rgba(0,200,128,.14)}}
  50%{{box-shadow:0 0 10px 3px rgba(0,200,128,.38);background:rgba(0,200,128,.24)}}
}}
@keyframes glowAmber{{
  0%,100%{{box-shadow:0 0 0 0 rgba(245,158,11,0);background:rgba(245,158,11,.1)}}
  50%{{box-shadow:0 0 8px 2px rgba(245,158,11,.32);background:rgba(245,158,11,.2)}}
}}
@keyframes glowRed{{
  0%,100%{{box-shadow:0 0 0 0 rgba(239,68,68,0);background:rgba(239,68,68,.08)}}
  50%{{box-shadow:0 0 8px 2px rgba(239,68,68,.3);background:rgba(239,68,68,.17)}}
}}
.dv-st-activo{{
  animation:glowGreen 2.4s ease-in-out infinite;
  color:#00C880;border:1px solid rgba(0,200,128,.4)
}}
.dv-st-dormido{{
  animation:glowAmber 3.2s ease-in-out infinite;
  color:#F59E0B;border:1px solid rgba(245,158,11,.35)
}}
.dv-st-inactivo{{
  animation:glowRed 3s ease-in-out infinite;
  color:#EF4444;border:1px solid rgba(239,68,68,.3)
}}

/* ══════════════════════════════════════════════
   6. SKELETON LOADER — shimmer cards
   ══════════════════════════════════════════════ */
@keyframes skelShimmer{{
  0%{{background-position:-500px 0}}
  100%{{background-position:500px 0}}
}}
.skel-overlay{{
  position:absolute;inset:0;z-index:20;
  background:linear-gradient(165deg,rgba(12,6,36,.99) 0%,rgba(8,4,22,.99) 100%);
  border-radius:inherit;pointer-events:none
}}
.skel-card{{
  margin:14px 16px;border-radius:16px;
  border:1px solid rgba(144,64,240,.1);
  padding:16px;background:rgba(14,8,38,.7)
}}
.skel-line{{
  height:12px;border-radius:6px;
  background:linear-gradient(90deg,
    rgba(144,64,240,.05) 0%,
    rgba(176,96,255,.13) 40%,
    rgba(210,140,255,.2) 50%,
    rgba(176,96,255,.13) 60%,
    rgba(144,64,240,.05) 100%);
  background-size:500px 100%;
  animation:skelShimmer 1.6s ease-in-out infinite
}}
.skel-line+.skel-line{{margin-top:10px}}
.skel-line.skel-sm{{height:9px;width:55%;margin-top:8px}}
.skel-line.skel-xs{{height:8px;width:28%;margin-top:8px}}
.skel-line.skel-lg{{height:17px;border-radius:8px}}
.skel-row{{display:flex;gap:10px;margin-top:10px}}
.skel-row .skel-line{{flex:1;margin-top:0}}
.skel-avatar{{
  width:46px;height:46px;border-radius:14px;flex-shrink:0;
  background:linear-gradient(90deg,rgba(144,64,240,.07),rgba(176,96,255,.14),rgba(144,64,240,.07));
  background-size:300px 100%;animation:skelShimmer 1.6s ease-in-out infinite
}}
.skel-card-row{{display:flex;gap:12px;align-items:center}}
.skel-card-info{{flex:1}}

/* ══════════════════════════════════════════════
   3. RIPPLE EFFECT — botones dispositivo
   ══════════════════════════════════════════════ */
.dv-btn{{position:relative;overflow:hidden}}
@keyframes rplAnim{{
  to{{transform:scale(4.5);opacity:0}}
}}
.rpl{{
  position:absolute;border-radius:50%;
  transform:scale(0);
  animation:rplAnim .55s cubic-bezier(.4,0,.2,1) forwards;
  background:rgba(255,255,255,.22);
  pointer-events:none;
}}
</style>
</head><body>
<div class="hdr">
  <div class="ico-wrap">
    <div class="ico">&#128225;</div>
    <span class="sig-ring sig-r1"></span>
    <span class="sig-ring sig-r2"></span>
    <span class="sig-ring sig-r3"></span>
  </div>
  <div class="hdr-info">
    <h1>AutoCall</h1>
    <p>Panel de administraci&#243;n</p>
  </div>
  <div class="badge" id="main-badge" data-target="{total}">0 llamadas</div>
  <div id="ws-status" title="Estado de conexi&#243;n en tiempo real"
       style="width:9px;height:9px;border-radius:50%;background:#E06070;flex-shrink:0;
              transition:background .3s;box-shadow:0 0 6px rgba(220,60,80,.5)"></div>
  <button id="theme-toggle" onclick="toggleTheme()" title="Cambiar tema" aria-label="Cambiar tema">
    <span class="tt-thumb" id="tt-thumb-ico">&#127769;</span>
    <span class="tt-side tt-moon">&#127769;</span>
    <span class="tt-side tt-sun">&#9728;&#65039;</span>
  </button>
  <a href="/admin-logout" class="logout">Salir &#8594;</a>
</div>

<div class="tabs">
  <a class="tab {h_on}" data-tab="h" href="#" onclick="showTab('h');return false;"><svg class="ti" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M2.25 6.75c0 8.284 6.716 15 15 15h2.25a2.25 2.25 0 002.25-2.25v-1.372c0-.516-.351-.966-.852-1.091l-4.423-1.106c-.44-.11-.902.055-1.173.417l-.97 1.293c-.282.376-.769.542-1.21.38a12.035 12.035 0 01-7.143-7.143c-.162-.441.004-.928.38-1.21l1.293-.97c.363-.271.527-.734.417-1.173L6.963 3.102a1.125 1.125 0 00-1.091-.852H4.5A2.25 2.25 0 002.25 4.5v2.25z"/></svg>Historial</a>
  <a class="tab {g_on}" data-tab="g" href="#" onclick="showTab('g');return false;"><svg class="ti" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M3 13.125C3 12.504 3.504 12 4.125 12h2.25c.621 0 1.125.504 1.125 1.125v6.75C7.5 20.496 6.996 21 6.375 21h-2.25A1.125 1.125 0 013 19.875v-6.75zM9.75 8.625c0-.621.504-1.125 1.125-1.125h2.25c.621 0 1.125.504 1.125 1.125v11.25c0 .621-.504 1.125-1.125 1.125h-2.25a1.125 1.125 0 01-1.125-1.125V8.625zM16.5 4.125c0-.621.504-1.125 1.125-1.125h2.25C20.496 3 21 3.504 21 4.125v15.75c0 .621-.504 1.125-1.125 1.125h-2.25a1.125 1.125 0 01-1.125-1.125V4.125z"/></svg>Gr&#225;fica</a>
  <a class="tab {d_on}" data-tab="d" href="#" onclick="showTab('d');return false;"><svg class="ti" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M10.5 1.5H8.25A2.25 2.25 0 006 3.75v16.5a2.25 2.25 0 002.25 2.25h7.5A2.25 2.25 0 0018 20.25V3.75a2.25 2.25 0 00-2.25-2.25H13.5m-3 0V3h3V1.5m-3 0h3m-3 8.25h3"/></svg>Dispositivos</a>
  <a class="tab {du_on}" data-tab="du" href="#" onclick="showTab('du');return false;"><svg class="ti" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M2.25 8.25h19.5M2.25 9h19.5m-16.5 5.25h6m-6 2.25h3m-3.75 3h15a2.25 2.25 0 002.25-2.25V6.75A2.25 2.25 0 0019.5 4.5h-15a2.25 2.25 0 00-2.25 2.25v10.5A2.25 2.25 0 004.5 19.5z"/></svg>Deudas</a>
</div>

<!-- Historial -->
<div class="sect" id="sec-h" style="{h_disp}">
  <div class="srch">
    <input type="text" id="q" placeholder="&#128269; Buscar n&#250;mero o nota..." oninput="fl()">
    <button class="exp-btn" onclick="showCsvConfirm()">&#8681; CSV</button>
    <span class="live-badge">
      <span class="live-dot" style="animation:pulse 1.8s ease-in-out infinite"></span>
      <span id="last-refresh">En vivo</span>
    </span>
  </div>
  <div class="csv-ov" id="csv-ov" onclick="if(event.target===this)hideCsvConfirm()">
    <div class="csv-modal">
      <div class="csv-modal-title">&#128190; Exportar CSV</div>
      <div class="csv-sect-lbl">Dispositivo</div>
      <div class="csv-dev-wrap">
        <div class="csv-dev-chips" id="csv-dev-chips">
          <span class="csv-days-load">Cargando...</span>
        </div>
      </div>
      <div class="csv-sect-lbl">Rango</div>
      <div class="csv-opt-row">
        <div class="csv-opt sel" id="csv-opt-all" onclick="csvOptSel('all')">
          <span class="csv-opt-ico">&#128230;</span>
          <span class="csv-opt-txt">Historial completo</span>
          <span class="csv-opt-chk" id="csv-chk-all">&#10003;</span>
        </div>
        <div class="csv-opt" id="csv-opt-day" onclick="csvOptSel('day')">
          <span class="csv-opt-ico">&#128197;</span>
          <span class="csv-opt-txt">D&#237;a espec&#237;fico</span>
          <span class="csv-opt-chk" id="csv-chk-day"></span>
        </div>
      </div>
      <div class="csv-date-wrap" id="csv-date-wrap" style="display:none">
        <div class="csv-days-list" id="csv-days-list">
          <span class="csv-days-load">Cargando...</span>
        </div>
      </div>
      <div class="csv-sect-lbl" style="margin-top:4px">Contenido</div>
      <div class="csv-opt-row">
        <div class="csv-opt sel" id="csv-opt-full" onclick="csvFieldsSel('full')">
          <span class="csv-opt-ico">&#128203;</span>
          <span class="csv-opt-txt">Info completa<span class="csv-opt-sub">Fecha, n&#250;mero, duraci&#243;n, nota...</span></span>
          <span class="csv-opt-chk" id="csv-chk-full">&#10003;</span>
        </div>
        <div class="csv-opt" id="csv-opt-nums" onclick="csvFieldsSel('numbers')">
          <span class="csv-opt-ico">&#128222;</span>
          <span class="csv-opt-txt">Solo n&#250;meros<span class="csv-opt-sub">Lista de n&#250;meros &#250;nicos, sin duplicados</span></span>
          <span class="csv-opt-chk" id="csv-chk-nums"></span>
        </div>
        <div class="csv-opt" id="csv-opt-ans" onclick="csvFieldsSel('answered')">
          <span class="csv-opt-ico">&#9989;</span>
          <span class="csv-opt-txt">Contestadas<span class="csv-opt-sub">N&#250;meros &#250;nicos con duraci&#243;n &#8805;7s</span></span>
          <span class="csv-opt-chk" id="csv-chk-ans"></span>
        </div>
        <div class="csv-opt" id="csv-opt-noans" onclick="csvFieldsSel('noresponse')">
          <span class="csv-opt-ico">&#128683;</span>
          <span class="csv-opt-txt">Sin respuesta<span class="csv-opt-sub">N&#250;meros &#250;nicos que no contestaron</span></span>
          <span class="csv-opt-chk" id="csv-chk-noans"></span>
        </div>
      </div>
      <div class="csv-modal-btns">
        <button class="csv-no-btn" onclick="hideCsvConfirm()">Cancelar</button>
        <button class="csv-ok-btn" onclick="doCsvDownload()">&#10003; Descargar</button>
      </div>
    </div>
  </div>
  <div class="days-wrap" id="calls-list">{filas}</div>
</div>


<!-- Gráfica -->
<div class="sect" id="sec-g" style="{g_disp}">
  <div class="chart-wrap">

    <!-- 4 contadores con datos reales pre-cargados del servidor -->
    <div class="stat-row" style="margin-bottom:0;gap:10px">

      <!-- HOY — grande, en vivo, con borde animado -->
      <div class="hoy-border-wrap">
      <div class="stat-card" style="border:none;background:linear-gradient(160deg,#160A38 0%,#0A0420 100%)">
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px">
          <span class="stat-lbl" style="color:#C880FF">&#128197; HOY</span>
          <span class="hoy-live" style="margin:0"><span class="hoy-dot"></span>EN VIVO</span>
        </div>
        <div class="stat-num" id="st-hoy" style="font-size:56px;color:#C880FF;-webkit-text-fill-color:#C880FF;background:none">{g_today}</div>
        <div class="stat-lbl" style="margin-top:4px">llamadas de hoy</div>
      </div>
      </div>

      <div style="display:flex;flex-direction:column;gap:10px;flex:3">
        <div style="display:flex;gap:10px">
          <!-- AYER -->
          <div class="stat-card" style="flex:1;min-width:80px">
            <span class="stat-ico">&#128344;</span>
            <div class="stat-num" id="st-ayer">{g_yesterday}</div>
            <div class="stat-lbl">Ayer</div>
          </div>
          <!-- 7 DÍAS -->
          <div class="stat-card" style="flex:1;min-width:80px">
            <span class="stat-ico">&#128200;</span>
            <div class="stat-num" id="st-semana">{g_week}</div>
            <div class="stat-lbl">7 d&#237;as</div>
          </div>
          <!-- TOTAL -->
          <div class="stat-card" style="flex:1;min-width:80px">
            <span class="stat-ico">&#128222;</span>
            <div class="stat-num" id="st-total">{total}</div>
            <div class="stat-lbl">Total</div>
          </div>
        </div>
      </div>

    </div>
    <div style="height:16px"></div>

    <!-- Tabla de llamadas por día — datos reales pre-cargados -->
    <div class="chart-box">
      <div class="chart-header">
        <div class="chart-title-wrap">
          <div class="chart-title">Llamadas por d&#237;a</div>
          <div class="chart-sub" id="chart-sub">Historial completo</div>
        </div>
        <div class="range-btns">
          <button class="rbtn on" id="rbtn-tabla"  onclick="showTable()">Tabla</button>
          <button class="rbtn"    id="rbtn-barras" onclick="loadChart('7d',this)">7 d&#237;as</button>
          <button class="rbtn"                     onclick="loadChart('3m',this)">3 meses</button>
          <button class="rbtn"                     onclick="loadChart('6m',this)">6 meses</button>
        </div>
      </div>

      <!-- Tabla (vista por defecto) -->
      <div id="view-tabla">
        <table class="day-table">
          <thead>
            <tr>
              <th>Fecha</th>
              <th class="th-num">Llamadas</th>
              <th></th>
            </tr>
          </thead>
          <tbody id="day-table-body">
            {table_rows}
          </tbody>
        </table>
      </div>

      <!-- Gráfico de barras (oculto por defecto, se muestra al elegir rango) -->
      <div id="view-barras" style="display:none">
        <div class="chart-sub" id="chart-sub-bars" style="font-size:11px;color:var(--t2);padding:4px 0 8px"></div>
        <div class="bars-wrap" id="chart-bars"></div>
      </div>
    </div>

  </div>
</div>

<!-- Dispositivos -->
<div class="sect" id="sec-d" style="{d_disp}">
  <div class="dv-header">
    <div>
      <div class="dv-h-title">Dispositivos</div>
      <div class="dv-h-sub">{len(devices)} registrado{'s' if len(devices) != 1 else ''}</div>
    </div>
    <button class="dv-add-btn" onclick="dvOpenAdd()">&#43; Nuevo</button>
  </div>
  <div class="dv-grid" id="dv-grid">{dev_rows}</div>
  <div class="dv-ov" id="dv-add-ov" onclick="if(event.target===this)dvCloseAdd()">
    <div class="dv-modal">
      <div class="dv-modal-title">Nuevo dispositivo <button class="dv-modal-close" onclick="dvCloseAdd()">&#10005;</button></div>
      <div class="dv-modal-row">
        <div class="dv-modal-lbl">C&#243;digo *</div>
        <input class="ei" id="new-dev-code" placeholder="CODIGO" maxlength="20"
               style="width:100%;font-family:monospace;letter-spacing:2px;text-transform:uppercase;color:#A060FF"
               oninput="this.value=this.value.toUpperCase().replace(/[^A-Z0-9_-]/g,'')">
      </div>
      <div class="dv-modal-row">
        <div class="dv-modal-lbl">Nombre (opcional)</div>
        <input class="ei" id="new-dev-name" placeholder="Nombre del dispositivo" style="width:100%">
      </div>
      <div class="dv-modal-actions">
        <button class="dv-modal-create" onclick="createDevice()">Crear dispositivo</button>
        <button class="dv-modal-cancel" onclick="dvCloseAdd()">Cancelar</button>
      </div>
    </div>
  </div>
</div>

<!-- ── Deudas tab ── -->
<div class="sect" style="{du_disp}" id="sec-du">
  <div class="du-nav">
    <div class="du-nav-inner">
      <button class="du-nav-btn on" id="du-nav-lista" onclick="duShowView('lista')"><span class="ti">&#128101;</span>Clientes</button>
      <button class="du-nav-btn" id="du-nav-agenda" onclick="duShowView('agenda')"><span class="ti">&#128467;</span>Agenda</button>
    </div>
  </div>
  <div id="du-lista-view">
    <div class="du-summary" id="du-summary" style="display:none">
      <div class="du-sum-top">
        <div class="du-sum-icon">&#128181;</div>
        <div class="du-sum-main">
          <div class="du-sum-total" id="du-sum-total">&#8364;0,00</div>
          <div class="du-sum-label">pendiente</div>
        </div>
        <div>
          <div class="du-sum-pct" id="du-sum-pct">0%</div>
          <div class="du-sum-pct-lbl">pagado</div>
        </div>
      </div>
      <div class="du-sum-bar-track">
        <div class="du-sum-bar-fill" id="du-sum-bar" style="width:0%"></div>
      </div>
      <div class="du-sum-stats">
        <div class="du-sum-stat">
          <div class="du-sum-stat-val" id="du-sum-stat-debt">&#8364;0</div>
          <div class="du-sum-stat-lbl">deuda total</div>
        </div>
        <div class="du-sum-stat">
          <div class="du-sum-stat-val" id="du-sum-stat-paid">&#8364;0</div>
          <div class="du-sum-stat-lbl">pagado</div>
        </div>
        <div class="du-sum-stat">
          <div class="du-sum-stat-val" id="du-sum-stat-clients">0</div>
          <div class="du-sum-stat-lbl">con deuda</div>
        </div>
      </div>
    </div>
    <div class="du-srch-wrap">
      <input class="du-srch" id="du-srch" type="search" placeholder="&#128269; Buscar cliente&#8230;" oninput="duSearch(this.value)" autocomplete="off">
    </div>
    <div class="du-list" id="du-list"></div>
  </div>
  <div id="du-agenda-view" style="display:none">
    <div class="du-ag-wrap" id="du-ag-wrap"></div>
  </div>
  <button class="du-fab" onclick="duOpenNew()">+</button>
</div>

<!-- Ficha panel Deudas -->
<div class="du-fp" id="du-fp">
  <div class="du-fp-hdr">
    <button class="du-fp-back" onclick="duCloseFicha()">&#8592;</button>
    <div class="du-fp-hdr-info">
      <div class="du-fp-hdr-name" id="du-fp-hdr-name"></div>
      <div class="du-fp-hdr-phone" id="du-fp-hdr-phone"></div>
    </div>
    <button class="du-fp-edit-btn" onclick="duEditClient()"><span class="du-fp-edit-ico">&#9998;</span><span>Editar</span></button>
    <button class="du-fp-del-btn" id="du-fp-del-btn" onclick="duDeleteClient()">&#128465;</button>
  </div>
  <div class="du-fp-body" id="du-fp-body"></div>
</div>

<!-- Modal nuevo/editar cliente Deudas -->
<div class="ac-overlay" id="du-cl-overlay" style="display:none" onclick="if(event.target===this)duCloseModal()">
  <div class="ac-modal">
    <div class="ac-drag"></div>
    <div class="ac-modal-title" id="du-cl-modal-title">Nuevo cliente</div>
    <div class="ac-field"><label class="ac-lbl">Nombre *</label>
      <input id="du-cl-name" class="ac-inp" type="text" placeholder="Nombre del cliente" autocomplete="off"></div>
    <div class="ac-field"><label class="ac-lbl">Tel&#233;fono</label>
      <input id="du-cl-phone" class="ac-inp" type="tel" placeholder="+34 600 000 000" inputmode="tel"></div>
    <div class="ac-field"><label class="ac-lbl">Deuda total (&#8364;)</label>
      <input id="du-cl-debt" class="ac-inp" type="number" placeholder="0,00" step="0.01" min="0" inputmode="decimal"></div>
    <div class="ac-field"><label class="ac-lbl">Notas</label>
      <input id="du-cl-notes" class="ac-inp" type="text" placeholder="Notas opcionales" autocomplete="off"></div>
    <div class="ac-modal-btns">
      <button class="ac-cancel" onclick="duCloseModal()">Cancelar</button>
      <button class="ac-save" onclick="duSaveClient()">Guardar</button>
    </div>
  </div>
</div>

<!-- Modal programar pago Deudas -->
<div class="ac-overlay" id="du-sch-overlay" style="display:none" onclick="if(event.target===this)duCloseSchModal()">
  <div class="ac-modal">
    <div class="ac-drag"></div>
    <div class="ac-modal-title">Programar pr&#243;ximo pago</div>
    <div class="ac-field"><label class="ac-lbl">Fecha (DD/MM/AAAA)</label>
      <input id="du-sch-date" class="ac-inp" type="text" placeholder="15/12/2026" inputmode="numeric" autocomplete="off"></div>
    <div class="ac-field"><label class="ac-lbl">Importe (&#8364;)</label>
      <input id="du-sch-amt" class="ac-inp" type="number" placeholder="0,00" step="0.01" min="0" inputmode="decimal"></div>
    <div class="ac-field"><label class="ac-lbl">Nota (opcional)</label>
      <input id="du-sch-note" class="ac-inp" type="text" placeholder="Concepto..." autocomplete="off"></div>
    <div class="ac-modal-btns">
      <button class="ac-cancel" onclick="duCloseSchModal()">Cancelar</button>
      <button class="ac-save" onclick="duSaveSchedule()">Programar</button>
    </div>
  </div>
</div>

<!-- Confirmación eliminar — bottom sheet compartido -->
<div id="del-confirm-ov" onclick="closeDelConfirm()"></div>
<div id="del-confirm-sheet">
  <div class="dc-drag"></div>
  <div class="dc-ico-wrap">&#128465;</div>
  <div class="dc-title" id="dc-title">&#191;Eliminar?</div>
  <div class="dc-sub" id="dc-sub">Esta acci&#243;n no se puede deshacer.</div>
  <div class="dc-btns">
    <button class="dc-btn-cancel" onclick="closeDelConfirm()">Cancelar</button>
    <button class="dc-btn-del" onclick="_doDelConfirm()">Eliminar</button>
  </div>
</div>

<style>
@keyframes pulse{{0%,100%{{opacity:1;transform:scale(1)}}50%{{opacity:.3;transform:scale(.6)}}}}
#toast{{position:fixed;bottom:84px;left:50%;transform:translateX(-50%) translateY(20px);
        background:#00C880;color:#fff;padding:12px 28px;border-radius:14px;
        font-size:14px;font-weight:700;z-index:9999;
        opacity:0;transition:opacity .25s,transform .25s;pointer-events:none;
        box-shadow:0 4px 20px rgba(0,200,128,.35);white-space:nowrap}}
#toast.err{{background:#E06070;box-shadow:0 4px 20px rgba(220,60,80,.35)}}
#toast.show{{opacity:1;transform:translateX(-50%) translateY(0)}}
</style>
<div id="toast"></div>
<script>
var dirty=new Set();
var _toastTimer=null;

function showToast(msg,isErr){{
  var t=document.getElementById('toast');
  if(!t)return;
  if(_toastTimer)clearTimeout(_toastTimer);
  t.innerHTML=msg;
  t.className=isErr?'err':'';
  void t.offsetWidth;
  t.classList.add('show');
  _toastTimer=setTimeout(function(){{t.classList.remove('show');}},2500);
}}

/* ── Utilidades ─────────────────────────────────────────────────────────────── */
function esc(s){{return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;')}}

function xhrGet(url,cb){{
  var x=new XMLHttpRequest();
  x.open('GET',url,true);
  x.withCredentials=true;
  x.onreadystatechange=function(){{
    if(x.readyState!==4)return;
    if(x.status===401){{window.location.href='/admin-panel';return;}}
    if(x.status===200){{try{{cb(JSON.parse(x.responseText));}}catch(e){{}}}}
  }};
  x.send();
}}

function xhrPost(url,data,cb,errCb){{
  var x=new XMLHttpRequest();
  x.open('POST',url,true);
  x.withCredentials=true;
  x.setRequestHeader('Content-Type','application/json');
  x.onreadystatechange=function(){{
    if(x.readyState!==4)return;
    if(x.status===401){{window.location.href='/admin-panel';return;}}
    if(x.status>=200&&x.status<300){{try{{cb(JSON.parse(x.responseText));}}catch(e){{cb({{}})}}}}
    else{{if(errCb)errCb(x.status);}}
  }};
  x.onerror=function(){{if(errCb)errCb(0);}};
  x.send(JSON.stringify(data));
}}

var _csvMode='all';
var _csvSelDay='';
var _csvFields='full';
var _csvDevice='all';
function showCsvConfirm(){{
  _csvMode='all'; _csvSelDay=''; _csvFields='full'; _csvDevice='all';
  var optAll=document.getElementById('csv-opt-all');
  var optDay=document.getElementById('csv-opt-day');
  var chkAll=document.getElementById('csv-chk-all');
  var chkDay=document.getElementById('csv-chk-day');
  var wrap=document.getElementById('csv-date-wrap');
  if(optAll)optAll.classList.add('sel');
  if(optDay)optDay.classList.remove('sel');
  if(chkAll)chkAll.innerHTML='&#10003;';
  if(chkDay)chkDay.innerHTML='';
  if(wrap)wrap.style.display='none';
  var oFull=document.getElementById('csv-opt-full');
  var oNums=document.getElementById('csv-opt-nums');
  var oAns=document.getElementById('csv-opt-ans');
  var oNoans=document.getElementById('csv-opt-noans');
  var cFull=document.getElementById('csv-chk-full');
  var cNums=document.getElementById('csv-chk-nums');
  var cAns=document.getElementById('csv-chk-ans');
  var cNoans=document.getElementById('csv-chk-noans');
  if(oFull)oFull.classList.add('sel');
  if(oNums)oNums.classList.remove('sel');
  if(oAns)oAns.classList.remove('sel');
  if(oNoans)oNoans.classList.remove('sel');
  if(cFull)cFull.innerHTML='&#10003;';
  if(cNums)cNums.innerHTML='';
  if(cAns)cAns.innerHTML='';
  if(cNoans)cNoans.innerHTML='';
  loadCsvDevices();
  document.getElementById('csv-ov').classList.add('show');
}}
function loadCsvDevices(){{
  var chips=document.getElementById('csv-dev-chips');
  if(!chips)return;
  chips.innerHTML='<span class="csv-days-load">Cargando...</span>';
  var x=new XMLHttpRequest();
  x.open('GET','/admin-csv-devices');
  x.onload=function(){{
    if(x.status===200){{
      try{{
        var data=JSON.parse(x.responseText);
        var devs=data.devices||[];
        var html='<div class="csv-dev-chip sel" data-code="all" onclick="csvSelDevice(this)">Todos</div>';
        devs.forEach(function(d){{
          html+='<div class="csv-dev-chip" data-code="'+d.code+'" onclick="csvSelDevice(this)">'+(d.name||d.code)+'</div>';
        }});
        chips.innerHTML=html;
        _csvDevice='all';
      }}catch(e){{chips.innerHTML='<span class="csv-days-load">Error</span>';}}
    }}
  }};
  x.onerror=function(){{chips.innerHTML='<span class="csv-days-load">Error de red</span>';}};
  x.send();
}}
function csvSelDevice(el){{
  document.querySelectorAll('.csv-dev-chip').forEach(function(c){{c.classList.remove('sel');}});
  el.classList.add('sel');
  _csvDevice=el.getAttribute('data-code');
  var wrap=document.getElementById('csv-date-wrap');
  if(wrap&&wrap.style.display!=='none'){{
    _csvSelDay='';
    loadCsvDays();
  }}
}}
function csvFieldsSel(f){{
  _csvFields=f;
  var ids=['full','nums','ans','noans'];
  ids.forEach(function(k){{
    var o=document.getElementById('csv-opt-'+k);
    var c=document.getElementById('csv-chk-'+k);
    if(o)o.classList.remove('sel');
    if(c)c.innerHTML='';
  }});
  var map={{'full':'full','numbers':'nums','answered':'ans','noresponse':'noans'}};
  var selKey=map[f]||'full';
  var selO=document.getElementById('csv-opt-'+selKey);
  var selC=document.getElementById('csv-chk-'+selKey);
  if(selO)selO.classList.add('sel');
  if(selC)selC.innerHTML='&#10003;';
}}
function hideCsvConfirm(){{
  document.getElementById('csv-ov').classList.remove('show');
}}
function csvOptSel(mode){{
  _csvMode=mode;
  var optAll=document.getElementById('csv-opt-all');
  var optDay=document.getElementById('csv-opt-day');
  var wrap=document.getElementById('csv-date-wrap');
  var chkAll=document.getElementById('csv-chk-all');
  var chkDay=document.getElementById('csv-chk-day');
  if(mode==='all'){{
    if(optAll)optAll.classList.add('sel');
    if(optDay)optDay.classList.remove('sel');
    if(chkAll)chkAll.innerHTML='&#10003;';
    if(chkDay)chkDay.innerHTML='';
    if(wrap)wrap.style.display='none';
  }}else{{
    if(optDay)optDay.classList.add('sel');
    if(optAll)optAll.classList.remove('sel');
    if(chkDay)chkDay.innerHTML='&#10003;';
    if(chkAll)chkAll.innerHTML='';
    if(wrap)wrap.style.display='block';
    loadCsvDays();
  }}
}}
function loadCsvDays(){{
  var list=document.getElementById('csv-days-list');
  if(!list)return;
  list.innerHTML='<span class="csv-days-load">Cargando...</span>';
  _csvSelDay='';
  var devQ=(_csvDevice&&_csvDevice!=='all')?'?device='+encodeURIComponent(_csvDevice):'';
  var x=new XMLHttpRequest();
  x.open('GET','/admin-csv-dates'+devQ);
  x.onload=function(){{
    if(x.status===200){{
      try{{
        var data=JSON.parse(x.responseText);
        var days=data.days||[];
        if(!days.length){{list.innerHTML='<span class="csv-days-load">Sin datos</span>';return;}}
        var html='';
        days.forEach(function(day){{
          html+='<div class="csv-day-chip" data-day="'+day+'" onclick="csvSelDay(this)">'+day+'</div>';
        }});
        list.innerHTML=html;
      }}catch(e){{list.innerHTML='<span class="csv-days-load">Error</span>';}}
    }}
  }};
  x.onerror=function(){{list.innerHTML='<span class="csv-days-load">Error de red</span>';}};
  x.send();
}}
function csvSelDay(el){{
  document.querySelectorAll('.csv-day-chip').forEach(function(c){{c.classList.remove('sel');}});
  el.classList.add('sel');
  _csvSelDay=el.getAttribute('data-day');
}}
function doCsvDownload(){{
  var fields=_csvFields||'full';
  var devParam=(_csvDevice&&_csvDevice!=='all')?'&device='+encodeURIComponent(_csvDevice):'';
  if(_csvMode==='day'){{
    if(!_csvSelDay){{showToast('Selecciona un día');return;}}
    /* _csvSelDay es ya ISO yyyy-mm-dd */
    var dateParam=_csvSelDay;
    hideCsvConfirm();
    location.href='/admin-export-csv?date='+dateParam+'&fields='+fields+devParam;
  }}else{{
    hideCsvConfirm();
    location.href='/admin-export-csv?fields='+fields+devParam;
  }}
}}

function toggleHist(btn){{
  var card=btn.closest('.cc');
  if(!card)return;
  var panel=card.querySelector('.cc-hist-panel');
  if(!panel)return;
  var open=panel.style.display!=='none';
  panel.style.display=open?'none':'';
  btn.classList.toggle('open',!open);
}}

var _duLoaded=false;
var _tabSeen=new Set(['h']);

function showTab(t){{
  ['h','g','d','du'].forEach(function(k){{
    var s=document.getElementById('sec-'+k);
    if(!s)return;
    if(k===t){{
      s.style.display='';
      /* 1. Tab fade-in animation */
      s.classList.remove('tab-entering');
      void s.offsetWidth; /* force reflow */
      s.classList.add('tab-entering');
      /* 6. Skeleton — solo en primera visita */
      if(!_tabSeen.has(t)){{
        _tabSeen.add(t);
        _injectSkel(s,t);
      }}
    }}else{{
      s.style.display='none';
    }}
  }});
  document.querySelectorAll('.tab').forEach(function(a){{
    a.classList.toggle('on',a.dataset.tab===t);
  }});
  if(t==='du'&&!_duLoaded){{_duLoaded=true;duLoad();}}
}}

function _injectSkel(sect,tab){{
  var ov=document.createElement('div');
  ov.className='skel-overlay';
  var html='';
  /* Layout skeleton según la pestaña */
  if(tab==='d'){{
    /* Dispositivos: avatar + líneas */
    for(var i=0;i<3;i++){{
      html+='<div class="skel-card"><div class="skel-card-row">'
        +'<div class="skel-avatar"></div>'
        +'<div class="skel-card-info">'
        +'<div class="skel-line skel-lg"></div>'
        +'<div class="skel-line skel-sm"></div>'
        +'</div></div>'
        +'<div class="skel-row" style="margin-top:14px">'
        +'<div class="skel-line"></div>'
        +'<div class="skel-line"></div>'
        +'<div class="skel-line"></div>'
        +'</div></div>';
    }}
  }}else if(tab==='g'){{
    /* Gráfica: stat cards + líneas de tabla */
    html+='<div class="skel-row" style="margin:14px 16px 0">'
      +'<div class="skel-card" style="margin:0;flex:2"><div class="skel-line skel-lg" style="height:48px;border-radius:12px"></div></div>'
      +'<div style="flex:3;display:flex;flex-direction:column;gap:10px">'
      +'<div class="skel-row" style="margin:0">'
      +'<div class="skel-card" style="margin:0;flex:1"><div class="skel-line skel-lg" style="height:28px"></div></div>'
      +'<div class="skel-card" style="margin:0;flex:1"><div class="skel-line skel-lg" style="height:28px"></div></div>'
      +'<div class="skel-card" style="margin:0;flex:1"><div class="skel-line skel-lg" style="height:28px"></div></div>'
      +'</div></div></div>';
    html+='<div class="skel-card" style="margin-top:16px">';
    for(var j=0;j<6;j++){{
      html+='<div class="skel-row" style="margin-top:'+(j===0?'0':'10')+'px">'
        +'<div class="skel-line" style="flex:1.2;margin:0"></div>'
        +'<div class="skel-line skel-sm" style="flex:0.5;margin:0"></div>'
        +'<div class="skel-line" style="flex:2;margin:0"></div>'
        +'</div>';
    }}
    html+='</div>';
  }}else{{
    /* Deudas / fallback: 3 tarjetas genéricas */
    for(var n=0;n<3;n++){{
      html+='<div class="skel-card">'
        +'<div class="skel-line skel-lg"></div>'
        +'<div class="skel-line skel-sm"></div>'
        +'<div class="skel-row"><div class="skel-line"></div><div class="skel-line skel-xs"></div></div>'
        +'</div>';
    }}
  }}
  ov.innerHTML=html;
  sect.insertBefore(ov,sect.firstChild);
  /* Fade out tras 400 ms */
  setTimeout(function(){{
    ov.style.transition='opacity .28s ease';
    ov.style.opacity='0';
    setTimeout(function(){{if(ov.parentNode)ov.parentNode.removeChild(ov);}},290);
  }},400);
}}

function fl(){{
  var q=document.getElementById('q');
  if(!q)return;
  var v=q.value.trim().toLowerCase();
  document.querySelectorAll('#calls-list .day-group').forEach(function(grp){{
    if(!v){{grp.style.display='';grp.querySelectorAll('.cc').forEach(function(cc){{cc.style.display='';}});return;}}
    var hasMatch=false;
    grp.querySelectorAll('.cc').forEach(function(cc){{
      var num=cc.querySelector('.num');
      var noteInp=cc.querySelector('.note-inp');
      var ok=(num&&num.textContent.toLowerCase().includes(v))||(noteInp&&noteInp.value.toLowerCase().includes(v));
      cc.style.display=ok?'':'none';
      if(ok)hasMatch=true;
    }});
    grp.style.display=hasMatch?'':'none';
    if(hasMatch)grp.classList.add('open');
  }});
  /* Mostrar/ocultar grupos de mes según contenido visible */
  document.querySelectorAll('#calls-list .month-group').forEach(function(mg){{
    if(!v){{mg.style.display='';return;}}
    var hasVis=false;
    mg.querySelectorAll('.day-group').forEach(function(g){{if(g.style.display!=='none')hasVis=true;}});
    mg.style.display=hasVis?'':'none';
    if(hasVis)mg.classList.add('open');
  }});
}}

/* ── Edición inline de duración en chips ────────────────────────────────── */
function _durSecs(raw){{
  if(!raw)return 0;
  var p=raw.split(':');
  if(p.length===2)return(+p[0])*60+(+p[1]);
  if(p.length===3)return(+p[0])*3600+(+p[1])*60+(+p[2]);
  return 0;
}}
function _durDisplay(raw){{
  if(!raw||raw==='0:00'||_durSecs(raw)<7)return '<span class="gc-dur gc-miss">Sin respuesta</span>';
  var parts=raw.split(':');
  var fmt=parts.length===2?((+parts[0]>0?parts[0]+'m ':'')+parts[1]+'s'):raw;
  return '<span class="gc-dur gc-ok">&#10003;&nbsp;'+fmt+'</span>';
}}
function editDur(btn){{
  var chip=btn.parentElement;
  if(chip.classList.contains('gc-editing'))return;
  var raw=chip.dataset.dur||'';
  var timeHtml=chip.querySelector('.gc-time').outerHTML;
  chip.classList.add('gc-editing');
  chip.innerHTML=timeHtml
    +'<input class="gc-dur-inp" value="'+raw+'" placeholder="ej: 1:30">'
    +'<button class="gc-sv-dur" onclick="saveDur(this.parentElement)">&#10003;</button>'
    +'<button class="gc-cn-dur" onclick="cancelDur(this.parentElement)">&#10005;</button>';
  var inp=chip.querySelector('.gc-dur-inp');
  if(inp){{
    inp.focus();inp.select();
    inp.addEventListener('keydown',function(e){{
      if(e.key==='Enter'){{e.preventDefault();saveDur(chip);}}
      if(e.key==='Escape'){{cancelDur(chip);}}
    }});
  }}
}}
function saveDur(chip){{
  var id=chip.dataset.id;
  var inp=chip.querySelector('.gc-dur-inp');
  var val=(inp?inp.value:'').trim();
  xhrPost('/admin-save',{{id:parseInt(id,10),duration:val}},
    function(){{
      chip.dataset.dur=val;
      chip.classList.remove('gc-editing');
      var timeHtml=chip.querySelector('.gc-time').outerHTML;
      chip.innerHTML=timeHtml+_durDisplay(val)+'<button class="gc-edit-btn" onclick="editDur(this)">&#9998;</button>';
      showToast('&#10003; Duraci&#243;n actualizada');
    }},
    function(){{showToast('Error al guardar',true);cancelDur(chip);}}
  );
}}
function cancelDur(chip){{
  var raw=chip.dataset.dur||'';
  chip.classList.remove('gc-editing');
  var timeHtml=chip.querySelector('.gc-time').outerHTML;
  chip.innerHTML=timeHtml+_durDisplay(raw)+'<button class="gc-edit-btn" onclick="editDur(this)">&#9998;</button>';
}}

/* ── Guardar nota / duración ─────────────────────────────────────────────── */
function sf(id,btn){{
  var durEl =document.getElementById('dur-' +id);
  var noteEl=document.getElementById('note-'+id);
  var dur =durEl ?durEl.value :'';
  var note=noteEl?noteEl.value:'';
  if(btn){{btn.textContent='...';btn.disabled=true;}}
  var payload={{id:id,note:note}};if(durEl)payload.duration=dur;
  xhrPost('/admin-save',payload,
    function(){{
      dirty.delete('dur-'+id);dirty.delete('note-'+id);
      // Confirmar visualmente en el propio campo (sin reconstruir la lista)
      if(noteEl){{noteEl.style.borderBottomColor='#00C880';noteEl.style.color='#EEE8FF';}}
      if(durEl) {{durEl.style.borderBottomColor='#00C880';}}
      setTimeout(function(){{
        if(noteEl){{noteEl.style.borderBottomColor='';noteEl.style.color='';}}
        if(durEl) durEl.style.borderBottomColor='';
      }},1800);
      showToast('&#10003; Nota guardada');
      if(btn){{btn.innerHTML='&#10003;';btn.style.background='#00A060';btn.style.color='#fff';}}
      setTimeout(function(){{
        if(btn){{btn.innerHTML='Guardar';btn.style.background='';btn.style.color='';btn.disabled=false;}}
      }},1800);
    }},
    function(status){{
      showToast('Error al guardar. Reint&#233;ntalo.',true);
      if(btn){{btn.textContent='Guardar';btn.disabled=false;}}
    }}
  );
}}

function saveName(code,btn){{
  var inp=document.getElementById('dn_'+code);
  btn.textContent='...';btn.disabled=true;
  xhrPost('/admin-device',{{code:code,name:inp?inp.value:''}},
    function(){{
      showToast('&#10003; Nombre guardado');
      if(inp){{inp.style.borderColor='#00C880';inp.style.boxShadow='0 0 0 3px rgba(0,200,128,.18)';setTimeout(function(){{inp.style.borderColor='';inp.style.boxShadow='';}},1800);}}
      btn.innerHTML='&#10003;';btn.style.background='#00A060';btn.style.color='#fff';
      setTimeout(function(){{btn.innerHTML='Guardar';btn.style.background='';btn.style.color='';btn.disabled=false;}},1500);
    }},
    function(s){{
      showToast('Error al guardar ('+s+')',true);
      btn.textContent='Guardar';btn.disabled=false;
    }}
  );
}}

function renameCode(oldCode,btn){{
  var newCode=document.getElementById('dc_'+oldCode).value.toUpperCase().trim();
  if(!newCode||newCode.length<2){{showToast('El c&#243;digo debe tener al menos 2 caracteres',true);return;}}
  btn.textContent='...';btn.disabled=true;
  xhrPost('/admin-rename-code',{{old_code:oldCode,new_code:newCode}},
    function(){{
      showToast('&#10003; C&#243;digo renombrado — recargando&#8230;');
      setTimeout(function(){{location.reload();}},1000);
    }},
    function(s){{
      showToast('Error al renombrar ('+s+')',true);
      btn.innerHTML='&#10003;';btn.disabled=false;
    }}
  );
}}

function dvOpenAdd(){{
  var ov=document.getElementById('dv-add-ov');
  if(ov)ov.classList.add('open');
  var ci=document.getElementById('new-dev-code');
  if(ci)setTimeout(function(){{ci.focus();}},80);
}}

function dvCloseAdd(){{
  var ov=document.getElementById('dv-add-ov');
  if(ov)ov.classList.remove('open');
  var ci=document.getElementById('new-dev-code');
  var ni=document.getElementById('new-dev-name');
  if(ci)ci.value='';
  if(ni)ni.value='';
}}

function toggleDevEdit(code){{
  var f=document.getElementById('dvedit_'+code);
  if(!f)return;
  var open=f.style.display==='block';
  f.style.display=open?'none':'block';
}}

function createDevice(){{
  var ci=document.getElementById('new-dev-code');
  var ni=document.getElementById('new-dev-name');
  var code=(ci?ci.value:'').toUpperCase().trim();
  var name=(ni?ni.value:'').trim();
  if(code.length<2){{showToast('El c&#243;digo debe tener al menos 2 caracteres',true);return;}}
  xhrPost('/admin-device-create',{{code:code,name:name}},
    function(){{
      showToast('&#10003; Dispositivo creado');
      dvCloseAdd();
      setTimeout(function(){{location.reload();}},700);
    }},
    function(s){{
      if(s===409)showToast('El c&#243;digo "'+code+'" ya existe',true);
      else showToast('Error al crear ('+s+')',true);
    }}
  );
}}

function deleteDevice(code,btn){{
  confirmDelete('¿Eliminar dispositivo?','Se eliminará el código "'+code+'" y no podrá recibir más llamadas.',function(){{
    if(btn){{btn.disabled=true;btn.textContent='...';}}
    xhrPost('/admin-device-delete',{{code:code}},
    function(){{
      showToast('Dispositivo eliminado');
      if(btn){{btn.disabled=false;btn.innerHTML='<span class="dv-btn-ico">&#128465;</span>Borrar';}}
      var row=document.getElementById('devrow-'+code);
      if(row)row.remove();
      var grid=document.getElementById('dv-grid');
      if(grid&&grid.querySelectorAll('.dv-card').length===0){{
        grid.innerHTML='<div class="dv-empty"><div class="dv-empty-ico">&#128241;</div><div class="dv-empty-txt">Sin dispositivos. Pulsa + Nuevo para a&#241;adir uno.</div></div>';
      }}
    }},
    function(s){{
      showToast('No se pudo eliminar ('+s+')',true);
      if(btn){{btn.disabled=false;btn.innerHTML='<span class="dv-btn-ico">&#128465;</span>Borrar';}}
    }}
  );
  }});
}}

/* ── Agrupación de llamadas por número ───────────────────────────────────── */
function _groupByNum(calls){{
  var groups=[],map={{}};
  calls.forEach(function(r){{
    if(!map[r.number]){{map[r.number]={{number:r.number,calls:[]}};groups.push(map[r.number]);}}
    map[r.number].calls.push(r);
  }});
  return groups;
}}

function buildGroupCard(grp){{
  var calls=grp.calls;
  var main=calls[0];
  var id=main.id;
  var note=(main.note||'').replace(/"/g,'&quot;');
  var devBadge=main.device?'<span class="dev-badge">'+esc(main.device)+'</span>':'';
  var num=grp.number;

  /* ── Total llamadas a este número en el histórico cargado ── */
  var allForNum=_allCalls.length>0?_allCalls.filter(function(r){{return r.number===num;}}):calls;
  var totalAll=allForNum.length;

  /* ── Chips de hoy ── */
  var chipsHtml='';
  calls.forEach(function(r){{
    var ts=r.ts||'';
    var raw=ts.indexOf(' ')>0?ts.slice(ts.indexOf(' ')+1):ts;
    var t=raw.length>=5?raw.slice(0,5):raw;
    var d=r.duration||'';
    var durStr;
    if(d&&d!=='0:00'&&_durSecs(d)>=7){{
      var parts=d.split(':');
      var dFmt=parts.length===2?(+parts[0]>0?parts[0]+'m ':'')+parts[1]+'s':d;
      durStr='<span class="gc-dur gc-ok">&#10003;&nbsp;'+esc(dFmt)+'</span>';
    }}else{{
      durStr='<span class="gc-dur gc-miss">Sin respuesta</span>';
    }}
    chipsHtml+='<div class="gc-chip" data-id="'+r.id+'" data-dur="'+esc(d)+'"><span class="gc-time">'+esc(t)+'</span>'+durStr+'<button class="gc-edit-btn" onclick="editDur(this)">&#9998;</button></div>';
  }});

  /* ── Historial días anteriores ── */
  var histTrigger='',histPanel='';
  if(_allCalls.length>0){{
    var curDay=_dayKey(main.ts||'');
    var today=_todayPfx(),ayer=_yestPfx();
    var hByDay={{}};
    _allCalls.forEach(function(r){{
      if(r.number!==num)return;
      var dk=_dayKey(r.ts);
      if(dk===curDay)return;
      if(!hByDay[dk])hByDay[dk]=[];
      hByDay[dk].push(r);
    }});
    var hDays=Object.keys(hByDay).sort(function(a,b){{return _sortKey(b).localeCompare(_sortKey(a));}});
    if(hDays.length>0){{
      histTrigger='<button class="cc-hist-trigger" onclick="toggleHist(this)">'
        +'<span class="cht-count">'+totalAll+'</span>'
        +'<span class="cht-label">veces llamado</span>'
        +'<span class="cht-arrow">&#9660;</span>'
        +'</button>';
      var blocksHtml=hDays.map(function(dk){{
        var dayCalls=hByDay[dk];
        var lbl=dk===ayer?'Ayer':(dk===today?'Hoy':dk.slice(8,10)+'/'+dk.slice(5,7));
        var callsHtml=dayCalls.map(function(r){{
          var ts=r.ts||'';
          var raw=ts.indexOf(' ')>0?ts.slice(ts.indexOf(' ')+1):ts;
          var t=raw.length>=5?raw.slice(0,5):raw;
          var d=r.duration||'';
          var dotCls='';var durHtml='';
          if(d&&d!=='0:00'&&_durSecs(d)>=7){{
            var parts=d.split(':');
            var dFmt=parts.length===2?(+parts[0]>0?parts[0]+'m ':'')+parts[1]+'s':d;
            dotCls=' ok';durHtml='<span class="cc-hist-call-dur">&#10003;&nbsp;'+dFmt+'</span>';
          }}
          return '<div class="cc-hist-call">'
            +'<span class="cc-hist-call-dot'+dotCls+'"></span>'
            +'<span class="cc-hist-call-time">'+t+'</span>'
            +durHtml
            +'</div>';
        }}).join('');
        return '<div class="cc-hist-day-block">'
          +'<div class="cc-hist-day-hdr">'
          +'<span class="cc-hist-day-name">'+lbl+'</span>'
          +'<span class="cc-hist-day-sub">'+dayCalls.length+'</span>'
          +'</div>'
          +callsHtml
          +'</div>';
      }}).join('');
      histPanel='<div class="cc-hist-panel" style="display:none">'+blocksHtml+'</div>';
    }}
  }}

  return '<div class="cc" id="card-'+id+'">'
    +'<div class="cc-row1"><div class="cc-num-wrap"><span class="num">'+esc(grp.number)+'</span></div>'+devBadge+'</div>'
    +'<div class="gc-chips">'+chipsHtml+'</div>'
    +(histTrigger||'')
    +(histPanel||'')
    +'<div class="cc-note-row">'
    +'<input class="note-inp" id="note-'+id+'" value="'+note+'"'
    +' placeholder="A&#241;ade una nota..." oninput="dirty.add(this.id)"'
    +' onkeydown="if(event.keyCode===13){{event.preventDefault();sf(this.id.slice(5),this.nextElementSibling)}}">'
    +'<button class="sv-btn" onclick="sf('+id+',this)">Guardar</button>'
    +'</div></div>';
}}

/* ── Helpers de agrupación por día ──────────────────────────────────────── */
function _dayKey(ts){{return ts?ts.slice(0,10):'0000-00-00';}}
function _sortKey(s){{return s;}}  /* ISO yyyy-mm-dd sorts lexicographically */
function _monthAbbr(m){{return ['','ENE','FEB','MAR','ABR','MAY','JUN','JUL','AGO','SEP','OCT','NOV','DIC'][m]||'???';}}
function _weekdayName(dayStr){{
  try{{var p=dayStr.split('-');var d=new Date(+p[0],+p[1]-1,+p[2]);
  return ['Domingo','Lunes','Martes','Miércoles','Jueves','Viernes','Sábado'][d.getDay()]||'';}}catch(e){{return '';}}
}}
function _todayPfx(){{
  var n=new Date();
  return n.getFullYear()+'-'+String(n.getMonth()+1).padStart(2,'0')+'-'+String(n.getDate()).padStart(2,'0');
}}
function _yestPfx(){{
  var n=new Date();n.setDate(n.getDate()-1);
  return n.getFullYear()+'-'+String(n.getMonth()+1).padStart(2,'0')+'-'+String(n.getDate()).padStart(2,'0');
}}
var _allCalls=[];
var _MESES_FULL=['','Enero','Febrero','Marzo','Abril','Mayo','Junio','Julio','Agosto','Septiembre','Octubre','Noviembre','Diciembre'];

function _buildDayHtml(dk,dc,today,ayer){{
  var gcls=dk===today?'g-today':(dk===ayer?'g-ayer':'');
  var p=dk.split('-');  /* ISO yyyy-mm-dd */
  var mon=_monthAbbr(+p[1]),wd=_weekdayName(dk),total=dc.length;
  var labelHtml=gcls==='g-today'?'<span class="dh-label">HOY</span>':(gcls==='g-ayer'?'<span class="dh-label">AYER</span>':'');
  var grps=_groupByNum(dc);
  var showG=gcls==='g-today'?grps.length:Math.min(5,grps.length);
  var ccHtml='';for(var i=0;i<showG;i++)ccHtml+=buildGroupCard(grps[i]);
  var hidden=total-(gcls==='g-today'?total:Math.min(5,dc.length));
  if(hidden>0)ccHtml+='<button class="ver-mas-btn" data-s="'+dk+'" onclick="loadMore(this)">&#8595;&nbsp;&nbsp;Ver '+hidden+' llamadas más</button>';
  return '<div class="day-group '+gcls+'" data-day="'+dk+'">'
    +'<div class="day-hdr" onclick="toggleDay(this)">'
    +'<div class="dh-date-block"><div class="dh-day-num">'+p[2]+'</div><div class="dh-month">'+mon+'</div><div class="dh-year">'+p[0]+'</div></div>'
    +'<div class="dh-info">'
    +'<div class="dh-label-row">'+labelHtml+'<span class="dh-weekday">'+wd+'</span></div>'
    +'<div class="dh-stats"><span class="dh-stat"><span class="dh-dot dot-calls"></span><b>'+total+'</b> llamadas</span>'
    +'</div></div>'
    +'<div class="dh-right"><div class="dh-count-big">'+total+'</div>'
    +'<div class="dh-count-lbl">'+(total===1?'llamada':'llamadas')+'</div>'
    +'<div class="dh-chevron">&#8964;</div></div></div>'
    +'<div class="day-calls">'+ccHtml+'</div></div>';
}}

function buildDaysHtml(calls){{
  var today=_todayPfx(),ayer=_yestPfx();
  var byDay={{}},order=[];
  calls.forEach(function(r){{var dk=_dayKey(r.ts);if(!byDay[dk]){{byDay[dk]=[];order.push(dk);}}byDay[dk].push(r);}});
  order.sort(function(a,b){{return _sortKey(b).localeCompare(_sortKey(a));}});

  /* Agrupar días por mes MM/YYYY — dk es ISO yyyy-mm-dd */
  var byMonth={{}},monthOrder=[];
  order.forEach(function(dk){{
    var p=dk.split('-');var mk=(p[1]||'00')+'/'+(p[0]||'0000');
    if(!byMonth[mk]){{byMonth[mk]=[];monthOrder.push(mk);}}
    byMonth[mk].push(dk);
  }});

  /* Mes actual para dejarlo abierto por defecto */
  var nowD=new Date();
  var curMk=String(nowD.getMonth()+1).padStart(2,'0')+'/'+nowD.getFullYear();

  var html='';
  monthOrder.forEach(function(mk){{
    var days=byMonth[mk];
    var mp=mk.split('/');
    var mName=_MESES_FULL[+mp[0]]||'???';
    var mYear=mp[1]||'';
    var mTotal=0;days.forEach(function(dk){{mTotal+=byDay[dk].length;}});
    var isOpen=mk===curMk;
    var daysHtml='';days.forEach(function(dk){{daysHtml+=_buildDayHtml(dk,byDay[dk],today,ayer);}});
    html+='<div class="month-group'+(isOpen?' open':'')+'" data-month="'+mk+'">'
      +'<div class="month-hdr" onclick="toggleMonth(this)">'
      +'<div class="mh-left">'
      +'<div class="mh-info"><div class="mh-name">'+mName+'</div>'
      +'<div class="mh-year">'+mYear+'</div></div></div>'
      +'<div class="mh-right">'
      +'<div class="mh-stats"><div class="mh-cnt">'+mTotal+'</div>'
      +'<div class="mh-cnt-lbl">llamadas</div></div>'
      +'<div class="mh-chv">&#8964;</div></div></div>'
      +'<div class="month-days">'+daysHtml+'</div></div>';
  }});
  return html||'<div class="call-empty">Sin llamadas todavía</div>';
}}
function toggleMonth(hdr){{hdr.closest('.month-group').classList.toggle('open');}}
function toggleDay(hdr){{hdr.closest('.day-group').classList.toggle('open');}}
function loadMore(btn){{
  var dk=btn.dataset.s;
  var dayCallsAll=_allCalls.filter(function(r){{return _dayKey(r.ts)===dk;}});
  var html='';_groupByNum(dayCallsAll).forEach(function(g){{html+=buildGroupCard(g);}});
  btn.closest('.day-calls').innerHTML=html;
}}

/* ── Stat cards + barra del gráfico ─────────────────────────────────────── */
function applyStats(d){{
  var e;
  e=document.getElementById('st-total');  if(e&&d.total    !=null)e.textContent=d.total;
  e=document.getElementById('st-hoy');    if(e&&d.today    !=null)e.textContent=d.today;
  e=document.getElementById('st-ayer');   if(e&&d.yesterday!=null)e.textContent=d.yesterday;
  e=document.getElementById('st-semana'); if(e&&d.week     !=null)e.textContent=d.week;
  var badge=document.querySelector('.badge');
  if(badge&&d.total!=null)badge.textContent=d.total+' llamadas';
  if(d.today!=null){{
    updateLastBar(d.today);
    _updateHoyBorder(d.today);
  }}
}}
function _lerpRgb(a,b,t){{
  return 'rgb('+Math.round(a[0]+(b[0]-a[0])*t)+','+Math.round(a[1]+(b[1]-a[1])*t)+','+Math.round(a[2]+(b[2]-a[2])*t)+')';
}}
function _updateHoyBorder(n){{
  var wrap=document.querySelector('.hoy-border-wrap');
  if(!wrap)return;
  var spd,c1,c2,c3,gr,gg,gb,ga;
  /* Fase 1 — 0–300: morado → fuego        (3s → 1s) */
  /* Fase 2 — 300–600: fuego → dorado       (1s → 0.4s) */
  /* Fase 3 — 600+:  dorado → blanco incand.(0.4s → 0.15s, tapa en 1000) */
  if(n<=300){{
    var t=n/300;
    spd=(3-t*2).toFixed(2)+'s';
    c1=_lerpRgb([104,32,200],[200,48,0],t);
    c2=_lerpRgb([176,96,255],[255,85,0],t);
    c3=_lerpRgb([224,112,255],[255,224,0],t);
    gr=Math.round(140+t*115); gg=Math.round(60+t*60); gb=Math.round(240-t*240);
    ga=(t*0.45).toFixed(2);
  }}else if(n<=600){{
    var t=(n-300)/300;
    spd=(1-t*0.6).toFixed(2)+'s';
    c1=_lerpRgb([200,48,0],[255,160,0],t);
    c2=_lerpRgb([255,85,0],[255,215,0],t);
    c3=_lerpRgb([255,224,0],[255,248,160],t);
    gr=255; gg=Math.round(120+t*95); gb=Math.round(0+t*60);
    ga=(0.45+t*0.25).toFixed(2);
  }}else{{
    var t=Math.min((n-600)/400,1);
    spd=(0.4-t*0.25).toFixed(2)+'s';
    c1=_lerpRgb([255,160,0],[255,240,180],t);
    c2=_lerpRgb([255,215,0],[255,255,230],t);
    c3=_lerpRgb([255,248,160],[255,255,255],t);
    gr=255; gg=Math.round(215+t*40); gb=Math.round(60+t*195);
    ga=(0.70+t*0.20).toFixed(2);
  }}
  wrap.style.setProperty('--hoy-spd',spd);
  wrap.style.setProperty('--hoy-c1',c1);
  wrap.style.setProperty('--hoy-c2',c2);
  wrap.style.setProperty('--hoy-c3',c3);
  var gs=Math.round(8+Math.min(n/1000,1)*44);
  wrap.style.boxShadow=n>15?'0 0 '+gs+'px rgba('+gr+','+gg+','+gb+','+ga+')':'';
}}

/* ── Historial de llamadas (agrupado) ───────────────────────────────────── */
var _busy=false;
var _busyTimer=null;
var _lastCallsHash='';
function refreshHistory(){{
  if(_busy)return;
  _busy=true;
  _busyTimer=setTimeout(function(){{_busy=false;}},8000);
  xhrGet('/admin-calls-json',function(d){{
    clearTimeout(_busyTimer);
    _busy=false;
    _allCalls=d.calls||[];
    /* Solo reconstruir el DOM si los datos han cambiado */
    var newHash=_allCalls.map(function(r){{return r.id+'|'+(r.duration||'')+'|'+(r.note||'');}}).join(',');
    var list=document.getElementById('calls-list');
    if(list&&newHash!==_lastCallsHash){{
      _lastCallsHash=newHash;
      var saved={{}};
      dirty.forEach(function(eid){{var el=document.getElementById(eid);if(el)saved[eid]=el.value;}});
      /* Guardar estado open/close del usuario antes de re-renderizar */
      var openState={{}},openMonths={{}};var hadGroups=false;
      list.querySelectorAll('.day-group').forEach(function(g){{
        openState[g.dataset.day]=g.classList.contains('open');hadGroups=true;
      }});
      list.querySelectorAll('.month-group').forEach(function(g){{
        openMonths[g.dataset.month]=g.classList.contains('open');
      }});
      list.innerHTML=buildDaysHtml(_allCalls);
      /* Restaurar estado open/close */
      if(hadGroups){{
        list.querySelectorAll('.day-group').forEach(function(g){{
          var dk=g.dataset.day;
          if(dk in openState){{if(openState[dk])g.classList.add('open');else g.classList.remove('open');}}
        }});
        list.querySelectorAll('.month-group').forEach(function(g){{
          var mk=g.dataset.month;
          if(mk in openMonths){{if(openMonths[mk])g.classList.add('open');else g.classList.remove('open');}}
        }});
      }}
      Object.keys(saved).forEach(function(eid){{
        var el=document.getElementById(eid);
        if(el){{el.value=saved[eid];el.style.borderBottomColor='#B060FF';dirty.add(eid);}}
      }});
      var q=document.getElementById('q');if(q&&q.value)fl();
    }}
    var lr=document.getElementById('last-refresh');
    if(lr)lr.textContent=new Date().toLocaleTimeString('es-ES');
    applyStats(d);
  }});
}}

/* ── Polling directo cada 3s — garantizado en WebView Android ──────────── */
setInterval(refreshHistory,3000);
refreshHistory();
/* Aplicar estado del borde HOY inmediatamente con el valor pre-renderizado */
_updateHoyBorder({g_today});

/* Refresco inmediato al volver al panel (minimizar/reabrir en Android) */
document.addEventListener('visibilitychange',function(){{
  if(!document.hidden)refreshHistory();
}});

/* ── WebSocket — push instantáneo cuando llega una llamada ──────────────── */
function initWS(){{
  var proto=window.location.protocol==='https:'?'wss:':'ws:';
  var ws=new WebSocket(proto+'//'+window.location.host+'/ws/live');
  ws.onopen=function(){{
    var s=document.getElementById('ws-status');
    if(s){{s.style.background='#00C880';s.style.boxShadow='0 0 6px rgba(0,200,128,.5)';}}
  }};
  ws.onmessage=function(ev){{
    try{{
      var d=JSON.parse(ev.data);
      if(d.type==='ping')return;
      applyStats(d);
      refreshHistory();
      refreshDayTable();
    }}catch(e){{}}
  }};
  ws.onerror=function(){{}};
  ws.onclose=function(){{
    var s=document.getElementById('ws-status');
    if(s){{s.style.background='#E06070';s.style.boxShadow='0 0 6px rgba(220,60,80,.5)';}}
    setTimeout(initWS,3000);
  }};
}}
initWS();

// ── Gráfico CSS puro — sin Chart.js ─────────────────────────────────────────
var _chartData  ={_json.dumps(chart_data)};
var _chartLabels={_json.dumps(chart_labels)};
var activeRange ='tabla';
var subLabels   ={{'7d':'&#218;ltimos 7 d&#237;as','3m':'&#218;ltimos 3 meses','6m':'&#218;ltimos 6 meses'}};

function renderBars(labels,data){{
  _chartLabels=labels.slice(); _chartData=data.slice();
  var wrap=document.getElementById('chart-bars');
  if(!wrap||!data.length)return;
  wrap.style.overflowX='';
  var subEl=document.getElementById('chart-sub-bars');
  if(subEl){{
    if(activeRange==='3m')subEl.innerHTML='Totales por mes &mdash; &#250;ltimos 3 meses';
    else if(activeRange==='6m')subEl.innerHTML='Totales por mes &mdash; &#250;ltimos 6 meses';
    else subEl.innerHTML='';
  }}
  var max=Math.max.apply(null,data.concat([1]));
  var html='';
  data.forEach(function(v,i){{
    var pct=max>0?Math.round(v/max*100):0;
    var isToday=(activeRange==='7d'&&i===data.length-1);
    var barCls='bar-fill'+(isToday?' today':'')+(v===0?' bar-zero':'');
    html+='<div class="bar-col">'+
      '<span class="bar-num" id="bnum-'+i+'">'+(v>0?v:'')+'</span>'+
      '<div class="bar-bg"><div class="'+barCls+'" id="bfill-'+i+'" style="height:'+(v>0?pct:0)+'%"></div></div>'+
      '<span class="bar-lbl">'+labels[i]+'</span>'+
      '</div>';
  }});
  wrap.innerHTML=html;
}}

function updateLastBar(newVal){{
  try{{
    if(!_chartData||!_chartData.length||activeRange!=='7d')return;
    var i=_chartData.length-1;
    _chartData[i]=newVal;
    var max=Math.max.apply(null,_chartData.concat([1]));
    _chartData.forEach(function(v,j){{
      var f=document.getElementById('bfill-'+j);
      var n=document.getElementById('bnum-'+j);
      if(f)f.style.height=(max>0?Math.round(v/max*100):0)+'%';
      if(n)n.textContent=v>0?v:'';
    }});
  }}catch(e){{}}
}}

function showTable(){{
  document.querySelectorAll('.rbtn').forEach(function(b){{b.classList.remove('on')}});
  var rt=document.getElementById('rbtn-tabla');if(rt)rt.classList.add('on');
  var vt=document.getElementById('view-tabla');  if(vt)vt.style.display='';
  var vb=document.getElementById('view-barras'); if(vb)vb.style.display='none';
  var el=document.getElementById('chart-sub');if(el)el.textContent='Historial completo';
  activeRange='tabla';
}}

function refreshDayTable(){{
  xhrGet('/admin-stats?range=7d',function(d){{
    var tbody=document.getElementById('day-table-body');
    if(!tbody)return;
    var labels=d.labels||[],data=d.data||[],stats=d.stats||{{}};
    var rows=tbody.querySelectorAll('tr');
    /* Paso 1: actualizar conteos de los días dentro del rango 7d */
    rows.forEach(function(row){{
      var dateCell=row.querySelector('.dt-date');
      var numCell=row.querySelector('.dt-num');
      if(!dateCell||!numCell)return;
      var dateText=dateCell.textContent.trim().substring(0,10);
      var idx=labels.indexOf(dateText);
      if(idx<0){{labels.forEach(function(l,i){{if(dateText.substring(0,5)===l)idx=i;}});}}
      if(idx>=0)numCell.textContent=data[idx];
    }});
    /* Paso 2: calcular el máximo global sobre TODAS las filas de la tabla */
    var globalMax=1;
    rows.forEach(function(row){{
      var n=parseInt((row.querySelector('.dt-num')||{{}}).textContent||'0',10)||0;
      if(n>globalMax)globalMax=n;
    }});
    /* Paso 3: recalcular barra y % de TODAS las filas con el máximo global */
    rows.forEach(function(row){{
      var numCell=row.querySelector('.dt-num');
      var barEl=row.querySelector('.dt-bar');
      var pctEl=row.querySelector('.dt-pct');
      if(!numCell)return;
      var n=parseInt(numCell.textContent||'0',10)||0;
      var pct=Math.round(n/globalMax*100);
      if(barEl)barEl.style.width=pct+'%';
      if(pctEl)pctEl.textContent=pct+'%';
    }});
    applyStats(stats);
  }});
}}

function loadChart(range,btn){{
  activeRange=range;
  document.querySelectorAll('.rbtn').forEach(function(b){{b.classList.remove('on')}});
  if(btn)btn.classList.add('on');
  var vt=document.getElementById('view-tabla');  if(vt)vt.style.display='none';
  var vb=document.getElementById('view-barras'); if(vb)vb.style.display='';
  var el=document.getElementById('chart-sub');if(el)el.innerHTML=subLabels[range]||'';
  var el2=document.getElementById('chart-sub-bars');if(el2)el2.innerHTML=subLabels[range]||'';
  xhrGet('/admin-stats?range='+range,function(d){{
    var labels=d.labels||[],data=d.data||[],stats=d.stats||{{}};
    renderBars(labels,data);
    applyStats(stats);
  }});
}}

// Render inmediato con datos pre-cargados en div oculto (listo si se abre gráfica)
renderBars(_chartLabels,_chartData);
// Refresco periódico
setInterval(function(){{
  if(activeRange==='tabla')refreshDayTable();
  else loadChart(activeRange,null);
}},30000);


/* ════════════════════════════════════════════════════════════════════
   DEUDAS TAB
   ════════════════════════════════════════════════════════════════════ */
var _duClients=[];
var _duFichaId=0;
var _duClMode='add';
var _duClEditId=0;
var _duAbonos=[];
var _duView='lista';
var _duDelPending=false;
var _duDelTimer=null;
var _duSrch='';

/* ── Color de avatar ── */
function duAvatarColor(name){{
  var colors=[
    'linear-gradient(135deg,#5020A8,#9030E0)',
    'linear-gradient(135deg,#1A5FA8,#2E8EE0)',
    'linear-gradient(135deg,#0A8060,#00C880)',
    'linear-gradient(135deg,#A85020,#E07030)',
    'linear-gradient(135deg,#A02050,#E03070)',
    'linear-gradient(135deg,#207890,#30B8D0)',
    'linear-gradient(135deg,#304080,#5068C0)',
    'linear-gradient(135deg,#602080,#A040C0)'
  ];
  if(!name)return colors[0];
  var code=0;
  for(var i=0;i<name.length;i++)code+=name.charCodeAt(i);
  return colors[code%colors.length];
}}

/* ── Formatear importe ── */
function duFmt(n){{
  var v=parseFloat(n||0);
  return (v<0?'-':'')+'€'+Math.abs(v).toFixed(2).replace('.',',');
}}

/* ── Parsear fecha DD/MM/YYYY → Date ── */
function duParseDate(s){{
  if(!s)return null;
  var p=s.split('/');
  if(p.length!==3)return null;
  var d=new Date(parseInt(p[2]),parseInt(p[1])-1,parseInt(p[0]));
  return isNaN(d.getTime())?null:d;
}}

/* ── Clase urgencia para próximo pago ── */
function duNextClass(dateStr){{
  var d=duParseDate(dateStr);
  if(!d)return 'upcoming';
  var today=new Date(); today.setHours(0,0,0,0);
  var diff=Math.round((d-today)/(1000*86400));
  if(diff<0)return 'overdue';
  if(diff===0)return 'today';
  if(diff<=7)return 'soon';
  return 'upcoming';
}}

/* ── Texto legible de fecha ── */
function duNextLabel(dateStr){{
  var cls=duNextClass(dateStr);
  var map={{overdue:'VENCIDO',today:'HOY',soon:'PRÓXIMA SEMANA',upcoming:'PRÓXIMO'}};
  return map[cls]||'PRÓXIMO';
}}

/* ── Cargar clientes y renderizar ── */
function duLoad(){{
  xhrGet('/clients',function(data){{
    _duClients=(data||[]).slice();
    _duClients.sort(function(a,b){{
      var pa=Math.max(0,parseFloat(a.total_debt||0)-parseFloat(a.total_abonado||0));
      var pb=Math.max(0,parseFloat(b.total_debt||0)-parseFloat(b.total_abonado||0));
      return pb-pa;
    }});
    duRenderList();
    duRenderAgenda();
  }});
}}

/* ── Render lista ── */
function duRenderList(){{
  var el=document.getElementById('du-list');
  if(!el)return;
  /* Summary hero */
  var totalPend=0,withDebt=0,totalDebt=0,totalPaid=0;
  _duClients.forEach(function(cl){{
    var debt=parseFloat(cl.total_debt||0);
    var paid=Math.min(parseFloat(cl.total_abonado||0),debt);
    var pend=Math.max(0,debt-paid);
    totalDebt+=debt;totalPaid+=paid;
    if(pend>0){{totalPend+=pend;withDebt++;}}
  }});
  var pct=totalDebt>0?Math.min(100,parseFloat(((totalPaid/totalDebt)*100).toFixed(2))):0;
  var sumEl=document.getElementById('du-summary');
  if(sumEl){{
    sumEl.style.display=_duClients.length?'flex':'none';
    var st=document.getElementById('du-sum-total');
    var sp=document.getElementById('du-sum-pct');
    var sb=document.getElementById('du-sum-bar');
    var sc1=document.getElementById('du-sum-stat-debt');
    var sc2=document.getElementById('du-sum-stat-paid');
    var sc3=document.getElementById('du-sum-stat-clients');
    if(st){{st.className='du-sum-total '+(totalPend>0?'has-debt':'saldado');st.textContent=duFmt(totalPend);}}
    if(sp)sp.textContent=(pct+'').replace('.',',')+'%';
    if(sb)setTimeout(function(){{sb.style.width=pct+'%';}},80);
    if(sc1)sc1.textContent=duFmt(totalDebt);
    if(sc2)sc2.textContent=duFmt(totalPaid);
    if(sc3)sc3.textContent=withDebt+(withDebt===1?' cliente':' clientes');
  }}
  /* Filtro búsqueda */
  var list=_duSrch
    ?_duClients.filter(function(cl){{
        var q=_duSrch;
        return (cl.name||'').toLowerCase().indexOf(q)>=0||(cl.phone||'').indexOf(q)>=0;
      }})
    :_duClients;
  if(!list.length){{
    el.innerHTML='<div class="du-empty">'+(_duClients.length?'Sin resultados para "'+_duSrch+'"':'No hay clientes a&#250;n.<br>Pulsa <b>+</b> para a&#241;adir el primero.')+'</div>';
    return;
  }}
  var h='';
  list.forEach(function(cl){{
    var debt=parseFloat(cl.total_debt||0);
    var paid=parseFloat(cl.total_abonado||0);
    var pend=Math.max(0,debt-paid);
    var pct=debt>0?Math.min(100,parseFloat(((paid/debt)*100).toFixed(2))):0;
    var pendClass=pend>0?'has-debt':'saldado';
    var pendTxt=pend>0?duFmt(pend):'Saldado &#10003;';
    var pendLbl=pend>0?'PENDIENTE':'AL D&#205;A';
    var initials=(cl.name||'?').substring(0,2).toUpperCase();
    var phone=cl.phone||'Sin tel&#233;fono';
    var nb='';
    if(cl.next_payment_date){{
      var nc=duNextClass(cl.next_payment_date);
      nb='<div class="du-next-badge '+nc+'">'+cl.next_payment_date.substring(0,5)+' &middot; '+duFmt(cl.next_payment_amount)+'</div>';
    }}
    var notes=cl.notes?'<div class="du-card-notes">'+cl.notes+'</div>':'';
    h+='<div class="du-card '+pendClass+'" data-cid="'+cl.id+'" onclick="duOpenFicha(parseInt(this.dataset.cid))">'
      +'<div class="du-avatar" style="background:'+duAvatarColor(cl.name)+'">'+initials+'</div>'
      +'<div class="du-info"><div class="du-name">'+cl.name+'</div>'
      +'<div class="du-phone">'+phone+'</div>'+notes+'</div>'
      +'<div class="du-right">'
      +'<div class="du-pend '+pendClass+'">'+pendTxt+'</div>'
      +'<div class="du-pend-lbl">'+pendLbl+'</div>'
      +'<div class="du-bar-wrap"><div class="du-bar-track"><div class="du-bar-fill" style="width:'+pct+'%"></div></div></div>'
      +nb+'</div></div>';
  }});
  el.innerHTML=h;
}}

function duSearch(v){{_duSrch=v.trim().toLowerCase();duRenderList();}}

/* ── Abrir ficha ── */
function duOpenFicha(id){{
  _duFichaId=id;
  _duDelPending=false;
  if(_duDelTimer){{clearTimeout(_duDelTimer);_duDelTimer=null;}}
  var btn=document.getElementById('du-fp-del-btn');
  if(btn)btn.innerHTML='&#128465;';
  var cl=_duClients.find(function(c){{return c.id===id;}});
  if(!cl)return;
  document.getElementById('du-fp-hdr-name').textContent=cl.name;
  document.getElementById('du-fp-hdr-phone').textContent=cl.phone||'';
  document.getElementById('du-fp').classList.add('open');
  duRenderFicha(id);
}}

/* ── Cerrar ficha ── */
function duCloseFicha(){{
  document.getElementById('du-fp').classList.remove('open');
  _duFichaId=0;
  _duAbonos=[];
  _duDelPending=false;
  if(_duDelTimer){{clearTimeout(_duDelTimer);_duDelTimer=null;}}
}}

/* ── Render cuerpo ficha ── */
function duRenderFicha(id){{
  var cl=_duClients.find(function(c){{return c.id===id;}});
  if(!cl)return;
  var debt=parseFloat(cl.total_debt||0);
  var paid=parseFloat(cl.total_abonado||0);
  var pend=Math.max(0,debt-paid);
  var pct=debt>0?Math.min(100,parseFloat(((paid/debt)*100).toFixed(2))):0;
  var pctTxt=(pct+'').replace('.',',')+'%';
  var pendClass=pend>0?'has-debt':'saldado';
  var pendTxt=pend>0?duFmt(pend):'Saldado ✓';
  var pendLbl=pend>0?'PENDIENTE':'AL DÍA';

  /* Próximo pago */
  var nextHtml='';
  if(cl.next_payment_date){{
    var cls=duNextClass(cl.next_payment_date);
    var lbl=duNextLabel(cl.next_payment_date);
    nextHtml='<div class="du-fp-next-card '+cls+'">'
      +'<div class="du-fp-next-lbl">'+lbl+'</div>'
      +'<div class="du-fp-next-date">&#128197; '+cl.next_payment_date+'</div>'
      +'<div class="du-fp-next-amt">'+duFmt(cl.next_payment_amount)+'</div>'
      +(cl.next_payment_note?'<div class="du-fp-next-note">'+cl.next_payment_note+'</div>':'')
      +'<div class="du-fp-next-actions">'
      +'<button class="du-fp-next-cobrar" data-cid="'+cl.id+'" onclick="duCobrarScheduled(parseInt(this.dataset.cid))">&#10003; Cobrar</button>'
      +'<button class="du-fp-next-edit" onclick="duOpenSchedule()">&#9998;</button>'
      +'<button class="du-fp-next-del" onclick="duClearSchedule()">&#10005;</button>'
      +'</div></div>';
  }}else{{
    nextHtml='<button class="du-fp-sched-btn" onclick="duOpenSchedule()">&#128197; Programar próximo pago</button>';
  }}

  var notesHtml=cl.notes?'<div class="du-fp-notes">'+cl.notes+'</div>':'';
  var html=''
    +'<div class="du-fp-hero">'
    +'<div class="du-fp-pend '+pendClass+'" id="du-fp-pend">'+pendTxt+'</div>'
    +'<div class="du-fp-pend-lbl" id="du-fp-pend-lbl">'+pendLbl+'</div>'
    +'<div class="du-fp-debt-row">'
    +'<div class="du-fp-debt-item"><div class="du-fp-debt-num">'+duFmt(debt)+'</div><div class="du-fp-debt-lbl">Deuda total</div></div>'
    +'<div class="du-fp-debt-item"><div class="du-fp-debt-num" style="color:#00C880">'+duFmt(paid)+'</div><div class="du-fp-debt-lbl">Pagado</div></div>'
    +'<div class="du-fp-debt-item"><div class="du-fp-debt-num" style="color:var(--p2)" id="du-fp-cobrado">'+pctTxt+'</div><div class="du-fp-debt-lbl">Cobrado</div></div>'
    +'</div>'
    +'<div class="du-fp-bar-track"><div class="du-fp-bar-fill" id="du-fp-bar" style="width:'+pct+'%"></div></div>'
    +'</div>'
    +notesHtml
    +'<div class="du-fp-sec">'
    +'<div class="du-fp-sec-lbl">&#128182; Registrar abono</div>'
    +'<div class="du-fp-abono-row">'
    +'<input id="du-abono-amt" class="abono-amt-inp" type="number" placeholder="€ Importe" step="0.01" min="0.01" inputmode="decimal">'
    +'<input id="du-abono-note" class="abono-note-inp" type="text" placeholder="Concepto (opcional)">'
    +'<button class="abono-add-btn" onclick="duAddAbono()">+ Añadir</button>'
    +'</div></div>'
    +'<div class="du-fp-sec-div"></div>'
    +'<div class="du-fp-sec"><div class="du-fp-sec-lbl">&#128197; Próximo pago</div>'
    +nextHtml+'</div>'
    +'<div class="du-fp-sec-div"></div>'
    +'<div class="du-fp-sec"><div class="du-fp-sec-lbl">&#128203; Historial de abonos</div>'
    +'<div class="abono-list" id="du-abono-list"><div class="abono-empty">Cargando…</div></div>'
    +'</div>'
    +'<div style="height:50px"></div>';

  document.getElementById('du-fp-body').innerHTML=html;
  duLoadAbonos(id);
}}

/* ── Cargar abonos ── */
function duLoadAbonos(id){{
  xhrGet('/client-abonos?id='+id,function(data){{
    _duAbonos=data||[];
    var el=document.getElementById('du-abono-list');
    if(!el)return;
    if(!_duAbonos.length){{
      el.innerHTML='<div class="abl-empty"><span class="abl-empty-ico">&#128203;</span>Sin abonos registrados</div>';
    }}else{{
      var MESES_L=['Enero','Febrero','Marzo','Abril','Mayo','Junio','Julio','Agosto','Septiembre','Octubre','Noviembre','Diciembre'];
      var MESES_C=['Ene','Feb','Mar','Abr','May','Jun','Jul','Ago','Sep','Oct','Nov','Dic'];
      function ablMonthKey(ts){{
        var p=(ts||'').split('/');if(p.length<3)return ts||'';
        return p[2].substring(0,4)+('0'+p[1]).slice(-2);
      }}
      function ablMonthLabel(ts){{
        var p=(ts||'').split('/');if(p.length<3)return ts||'';
        return MESES_L[parseInt(p[1],10)-1]+' '+p[2].substring(0,4);
      }}
      function ablFmtDate(ts){{
        var p=(ts||'').split('/');if(p.length<3)return ts||'';
        var t=p[2]&&p[2].length>5?p[2].substring(5,10):'';
        return p[0]+' '+MESES_C[parseInt(p[1],10)-1]+(t?' · '+t:'');
      }}
      /* Acumulado de más antiguo a más reciente */
      var rev=_duAbonos.slice().reverse();
      var accums=[];var run=0;
      rev.forEach(function(a){{run+=parseFloat(a.amount||0);accums.push(run);}});
      accums.reverse();
      /* Resumen */
      var total=accums[0]||0;
      var cnt=_duAbonos.length;
      /* Agrupar por mes */
      var months=[],mMap={{}};
      _duAbonos.forEach(function(a,j){{
        var mk=ablMonthKey(a.created_at||'');
        if(!mMap[mk]){{mMap[mk]={{label:ablMonthLabel(a.created_at||''),total:0,entries:[]}};months.push(mk);}}
        mMap[mk].total+=parseFloat(a.amount||0);
        mMap[mk].entries.push({{a:a,accum:accums[j]}});
      }});
      /* HTML */
      var h='<div class="abl-wrap">'
        +'<div class="abl-summary">'
        +'<span class="abl-sum-count">'+cnt+' '+(cnt===1?'pago':'pagos')+'</span>'
        +'<span class="abl-sum-total">'+duFmt(total)+' pagados</span>'
        +'</div>';
      months.forEach(function(mk){{
        var mg=mMap[mk];
        h+='<div class="abl-month-grp">'
          +'<div class="abl-month-hdr"><div class="abl-month-line"></div>'
          +'<span class="abl-month-name">'+mg.label+'</span>'
          +'<span class="abl-month-amt">'+duFmt(mg.total)+'</span>'
          +'<div class="abl-month-line"></div></div>'
          +'<div class="abl-tl">';
        mg.entries.forEach(function(e){{
          var a=e.a,accum=e.accum;
          var noteHtml=a.note
            ?'<span class="abl-entry-note">'+a.note+'</span>'
            :'<span class="abl-entry-no-note">Sin concepto</span>';
          h+='<div class="abl-entry">'
            +'<div class="abl-entry-top">'
            +'<span class="abl-entry-date">'+ablFmtDate(a.created_at||'')+'</span>'
            +'<button class="abl-del-btn" data-aid="'+a.id+'" onclick="duDeleteAbono(parseInt(this.dataset.aid),this)" title="Eliminar">&#10005;</button>'
            +'</div>'
            +'<div class="abl-entry-main">'+noteHtml+'<span class="abl-entry-amt">+'+duFmt(a.amount)+'</span></div>'
            +'<div class="abl-entry-accum">Acum. '+duFmt(accum)+'</div>'
            +'</div>';
        }});
        h+='</div></div>';
      }});
      h+='</div>';
      el.innerHTML=h;
    }}
    duUpdateHero();
  }});
}}

/* ── Actualizar hero con abonos locales ── */
function duUpdateHero(){{
  var cl=_duClients.find(function(c){{return c.id===_duFichaId;}});
  if(!cl)return;
  var debt=parseFloat(cl.total_debt||0);
  var paid=_duAbonos.reduce(function(s,a){{return s+parseFloat(a.amount||0);}},0);
  var pend=Math.max(0,debt-paid);
  var pct=debt>0?Math.min(100,parseFloat(((paid/debt)*100).toFixed(2))):0;
  var pctTxt=(pct+'').replace('.',',')+'%';
  var pendClass=pend>0?'has-debt':'saldado';
  var pendTxt=pend>0?duFmt(pend):'Saldado ✓';
  var pendLbl=pend>0?'PENDIENTE':'AL DÍA';
  var ep=document.getElementById('du-fp-pend');
  var el=document.getElementById('du-fp-pend-lbl');
  var eb=document.getElementById('du-fp-bar');
  var ec=document.getElementById('du-fp-cobrado');
  if(ep){{ep.className='du-fp-pend '+pendClass;ep.textContent=pendTxt;}}
  if(el){{el.textContent=pendLbl;}}
  if(eb){{eb.style.width=pct+'%';}}
  if(ec){{ec.textContent=pctTxt;}}
}}

/* ── Añadir abono ── */
function duAddAbono(){{
  var amt=parseFloat(document.getElementById('du-abono-amt').value||0);
  var note=(document.getElementById('du-abono-note').value||'').trim();
  if(!amt||amt<=0){{showToast('Introduce un importe válido',true);return;}}
  xhrPost('/abono-add',{{client_id:_duFichaId,amount:amt,note:note}},
    function(){{
      document.getElementById('du-abono-amt').value='';
      document.getElementById('du-abono-note').value='';
      duLoadAbonos(_duFichaId);
      xhrGet('/clients',function(data){{
        _duClients=(data||[]).slice();
        _duClients.sort(function(a,b){{
          var pa=Math.max(0,parseFloat(a.total_debt||0)-parseFloat(a.total_abonado||0));
          var pb=Math.max(0,parseFloat(b.total_debt||0)-parseFloat(b.total_abonado||0));
          return pb-pa;
        }});
        duRenderList();
      }});
      showToast('Abono registrado ✔');
    }},
    function(){{showToast('Error al registrar abono',true);}}
  );
}}

/* ── Bottom sheet confirmación eliminar ── */
var _dcCallback=null;
function confirmDelete(title,sub,cb){{
  _dcCallback=cb;
  document.getElementById('dc-title').textContent=title;
  document.getElementById('dc-sub').textContent=sub||'Esta acción no se puede deshacer.';
  document.getElementById('del-confirm-ov').classList.add('open');
  document.getElementById('del-confirm-sheet').classList.add('open');
}}
function closeDelConfirm(){{
  document.getElementById('del-confirm-ov').classList.remove('open');
  document.getElementById('del-confirm-sheet').classList.remove('open');
  setTimeout(function(){{_dcCallback=null;}},340);
}}
function _doDelConfirm(){{
  var fn=_dcCallback;
  closeDelConfirm();
  if(fn)setTimeout(fn,220);
}}

/* ── Eliminar abono ── */
function duDeleteAbono(id,btn){{
  confirmDelete('¿Eliminar este abono?','Esta acción no se puede deshacer.',function(){{
    xhrPost('/abono-delete',{{id:id}},
      function(){{
        duLoadAbonos(_duFichaId);
        xhrGet('/clients',function(data){{
          _duClients=(data||[]).slice();
          _duClients.sort(function(a,b){{
            var pa=Math.max(0,parseFloat(a.total_debt||0)-parseFloat(a.total_abonado||0));
            var pb=Math.max(0,parseFloat(b.total_debt||0)-parseFloat(b.total_abonado||0));
            return pb-pa;
          }});
          duRenderList();
        }});
      }},
      function(){{showToast('Error al eliminar',true);}}
    );
  }});
}}

/* ── Cobrar pago programado ── */
function duCobrarScheduled(clientId){{
  var cl=_duClients.find(function(c){{return c.id===clientId;}});
  if(!cl||!cl.next_payment_amount)return;
  var amt=parseFloat(cl.next_payment_amount||0);
  if(amt<=0){{showToast('El importe programado no es válido',true);return;}}
  xhrPost('/abono-add',{{client_id:clientId,amount:amt,note:'Pago programado'}},
    function(){{
      xhrPost('/client-schedule',{{id:clientId,date:'',amount:0,note:''}},
        function(){{
          xhrGet('/clients',function(data){{
            _duClients=(data||[]).slice();
            _duClients.sort(function(a,b){{
              var pa=Math.max(0,parseFloat(a.total_debt||0)-parseFloat(a.total_abonado||0));
              var pb=Math.max(0,parseFloat(b.total_debt||0)-parseFloat(b.total_abonado||0));
              return pb-pa;
            }});
            duRenderList();
            duRenderAgenda();
            if(_duFichaId===clientId)duRenderFicha(clientId);
          }});
          showToast('Cobrado ✔ '+duFmt(amt));
        }},
        function(){{showToast('Error al limpiar agenda',true);}}
      );
    }},
    function(){{showToast('Error al registrar cobro',true);}}
  );
}}

/* ── Programar pago — abrir modal ── */
function duOpenSchedule(){{
  var cl=_duFichaId?_duClients.find(function(c){{return c.id===_duFichaId;}}):null;
  document.getElementById('du-sch-date').value=cl&&cl.next_payment_date?cl.next_payment_date:'';
  document.getElementById('du-sch-amt').value=cl&&cl.next_payment_amount?cl.next_payment_amount:'';
  document.getElementById('du-sch-note').value=cl&&cl.next_payment_note?cl.next_payment_note:'';
  document.getElementById('du-sch-overlay').style.display='flex';
}}

function duCloseSchModal(){{
  document.getElementById('du-sch-overlay').style.display='none';
}}

function duSaveSchedule(){{
  var date=(document.getElementById('du-sch-date').value||'').trim();
  var amt=parseFloat(document.getElementById('du-sch-amt').value||0);
  var note=(document.getElementById('du-sch-note').value||'').trim();
  if(!date){{showToast('Introduce una fecha',true);return;}}
  if(!/^\d{{2}}\/\d{{2}}\/\d{{4}}$/.test(date)){{showToast('Formato: DD/MM/AAAA',true);return;}}
  if(!amt||amt<=0){{showToast('Introduce un importe válido',true);return;}}
  xhrPost('/client-schedule',{{id:_duFichaId,date:date,amount:amt,note:note}},
    function(){{
      duCloseSchModal();
      xhrGet('/clients',function(data){{
        _duClients=(data||[]).slice();
        _duClients.sort(function(a,b){{
          var pa=Math.max(0,parseFloat(a.total_debt||0)-parseFloat(a.total_abonado||0));
          var pb=Math.max(0,parseFloat(b.total_debt||0)-parseFloat(b.total_abonado||0));
          return pb-pa;
        }});
        duRenderList();
        duRenderAgenda();
        if(_duFichaId)duRenderFicha(_duFichaId);
      }});
      showToast('Pago programado ✔');
    }},
    function(){{showToast('Error al programar',true);}}
  );
}}

function duClearSchedule(){{
  xhrPost('/client-schedule',{{id:_duFichaId,date:'',amount:0,note:''}},
    function(){{
      xhrGet('/clients',function(data){{
        _duClients=(data||[]).slice();
        _duClients.sort(function(a,b){{
          var pa=Math.max(0,parseFloat(a.total_debt||0)-parseFloat(a.total_abonado||0));
          var pb=Math.max(0,parseFloat(b.total_debt||0)-parseFloat(b.total_abonado||0));
          return pb-pa;
        }});
        duRenderList();
        duRenderAgenda();
        if(_duFichaId)duRenderFicha(_duFichaId);
      }});
      showToast('Pago eliminado');
    }},
    function(){{showToast('Error',true);}}
  );
}}

/* ── Crear / Editar cliente ── */
function duOpenNew(){{
  _duClMode='add';
  _duClEditId=0;
  document.getElementById('du-cl-modal-title').textContent='Nuevo cliente';
  document.getElementById('du-cl-name').value='';
  document.getElementById('du-cl-phone').value='';
  document.getElementById('du-cl-debt').value='';
  document.getElementById('du-cl-notes').value='';
  document.getElementById('du-cl-overlay').style.display='flex';
  setTimeout(function(){{document.getElementById('du-cl-name').focus();}},200);
}}

function duEditClient(){{
  var cl=_duFichaId?_duClients.find(function(c){{return c.id===_duFichaId;}}):null;
  if(!cl)return;
  _duClMode='edit';
  _duClEditId=cl.id;
  document.getElementById('du-cl-modal-title').textContent='Editar cliente';
  document.getElementById('du-cl-name').value=cl.name||'';
  document.getElementById('du-cl-phone').value=cl.phone||'';
  document.getElementById('du-cl-debt').value=cl.total_debt||'';
  document.getElementById('du-cl-notes').value=cl.notes||'';
  document.getElementById('du-cl-overlay').style.display='flex';
}}

function duCloseModal(){{
  document.getElementById('du-cl-overlay').style.display='none';
}}

function duSaveClient(){{
  var name=(document.getElementById('du-cl-name').value||'').trim();
  if(!name){{showToast('El nombre es obligatorio',true);return;}}
  var phone=(document.getElementById('du-cl-phone').value||'').trim();
  var debt=parseFloat(document.getElementById('du-cl-debt').value||0)||0;
  var notes=(document.getElementById('du-cl-notes').value||'').trim();
  var endpoint=_duClMode==='edit'?'/client-edit':'/client-add';
  var payload={{name:name,phone:phone,total_debt:debt,notes:notes,payment_day:0}};
  if(_duClMode==='edit')payload.id=_duClEditId;
  xhrPost(endpoint,payload,
    function(resp){{
      duCloseModal();
      xhrGet('/clients',function(data){{
        _duClients=(data||[]).slice();
        _duClients.sort(function(a,b){{
          var pa=Math.max(0,parseFloat(a.total_debt||0)-parseFloat(a.total_abonado||0));
          var pb=Math.max(0,parseFloat(b.total_debt||0)-parseFloat(b.total_abonado||0));
          return pb-pa;
        }});
        duRenderList();
        if(_duClMode==='edit'&&_duFichaId){{
          duRenderFicha(_duFichaId);
          document.getElementById('du-fp-hdr-name').textContent=name;
          document.getElementById('du-fp-hdr-phone').textContent=phone;
        }}else if(resp&&resp.id){{
          duOpenFicha(resp.id);
        }}
      }});
      showToast(_duClMode==='edit'?'Cliente actualizado ✔':'Cliente creado ✔');
    }},
    function(){{showToast('Error al guardar',true);}}
  );
}}

/* ── Eliminar cliente ── */
function duDeleteClient(){{
  if(!_duFichaId)return;
  var cl=_duClients.find(function(c){{return c.id===_duFichaId;}});
  var nombre=cl?cl.name:'este cliente';
  confirmDelete('¿Eliminar a '+nombre+'?','Se borrarán también todos sus abonos registrados.',function(){{
    xhrPost('/client-delete',{{id:_duFichaId}},
      function(){{
        duCloseFicha();
        xhrGet('/clients',function(data){{
          _duClients=(data||[]).slice();
          _duClients.sort(function(a,b){{
            var pa=Math.max(0,parseFloat(a.total_debt||0)-parseFloat(a.total_abonado||0));
            var pb=Math.max(0,parseFloat(b.total_debt||0)-parseFloat(b.total_abonado||0));
            return pb-pa;
          }});
          duRenderList();
          duRenderAgenda();
        }});
        showToast('Cliente eliminado');
      }},
      function(){{showToast('Error al eliminar',true);}}
    );
  }});
}}

/* ── Render agenda ── */
function duRenderAgenda(){{
  var el=document.getElementById('du-ag-wrap');
  if(!el)return;
  var groups={{overdue:[],today:[],soon:[],upcoming:[]}};
  _duClients.forEach(function(cl){{
    if(!cl.next_payment_date)return;
    var cls=duNextClass(cl.next_payment_date);
    groups[cls].push(cl);
  }});
  var total=groups.overdue.length+groups.today.length+groups.soon.length+groups.upcoming.length;
  if(!total){{
    el.innerHTML='<div class="du-ag-empty">No hay pagos programados.<br>Entra en una ficha y pulsa <b>Programar pr&#243;ximo pago</b>.</div>';
    return;
  }}
  /* Total importe programado */
  var grandTotal=0;
  ['overdue','today','soon','upcoming'].forEach(function(k){{
    groups[k].forEach(function(cl){{grandTotal+=parseFloat(cl.next_payment_amount||0);}});
  }});
  /* Banner resumen */
  var h='<div class="du-ag-banner">'
    +'<div class="du-ag-banner-ico">&#128467;</div>'
    +'<div class="du-ag-banner-main">'
    +'<div class="du-ag-banner-total">'+duFmt(grandTotal)+'</div>'
    +'<div class="du-ag-banner-lbl">total programado</div>'
    +'</div>'
    +'<div class="du-ag-banner-right">'
    +'<div class="du-ag-banner-num">'+total+'</div>'
    +'<div class="du-ag-banner-num-lbl">'+(total===1?'pago':'pagos')+'</div>'
    +'</div>'
    +'</div>';
  var grpDef=[
    {{key:'overdue',label:'<span class="ag-em">&#128293;</span>Vencidos'}},
    {{key:'today',label:'<span class="ag-em">&#9889;</span>Hoy'}},
    {{key:'soon',label:'<span class="ag-em">&#128198;</span>Esta semana'}},
    {{key:'upcoming',label:'<span class="ag-em">&#128467;</span>Pr&#243;ximos'}}
  ];
  grpDef.forEach(function(g){{
    var items=groups[g.key];
    if(!items.length)return;
    var grpTotal=items.reduce(function(s,cl){{return s+parseFloat(cl.next_payment_amount||0);}},0);
    h+='<div class="du-ag-grp">'
      +'<div class="du-ag-grp-hdr '+g.key+'">'
      +g.label
      +'<span class="du-ag-grp-hdr-sum">'+duFmt(grpTotal)+'</span>'
      +'<span class="du-ag-grp-hdr-cnt">'+items.length+'</span>'
      +'</div>';
    items.forEach(function(cl){{
      var d=duParseDate(cl.next_payment_date);
      var today=new Date();today.setHours(0,0,0,0);
      var diff=d?Math.round((d-today)/(1000*86400)):0;
      var daysLbl=g.key==='today'?'HOY'
        :g.key==='overdue'?(diff===-1?'AYER':'HACE '+Math.abs(diff)+' D&#205;AS')
        :diff===1?'MA&#209;ANA'
        :('EN '+diff+' D&#205;AS');
      var initials=(cl.name||'?').substring(0,2).toUpperCase();
      h+='<div class="du-ag-item '+g.key+'">'
        +'<div class="du-ag-av" style="background:'+duAvatarColor(cl.name)+'">'+initials+'</div>'
        +'<div class="du-ag-info">'
        +'<div class="du-ag-name">'+cl.name+'</div>'
        +(cl.phone?'<div class="du-ag-phone">'+cl.phone+'</div>':'')
        +'</div>'
        +'<div class="du-ag-right">'
        +'<div class="du-ag-amt">'+duFmt(cl.next_payment_amount)+'</div>'
        +'<div class="du-ag-days '+g.key+'">'+daysLbl+'</div>'
        +'</div>'
        +'<button class="du-ag-cobrar" data-cid="'+cl.id+'" onclick="duCobrarScheduled(parseInt(this.dataset.cid))">&#128176; Cobrar</button>'
        +'</div>';
    }});
    h+='</div>';
  }});
  el.innerHTML=h;
}}

/* ── Cambiar vista lista/agenda ── */
function duShowView(v){{
  _duView=v;
  document.getElementById('du-lista-view').style.display=v==='lista'?'':'none';
  document.getElementById('du-agenda-view').style.display=v==='agenda'?'':'none';
  document.getElementById('du-nav-lista').className='du-nav-btn'+(v==='lista'?' on':'');
  document.getElementById('du-nav-agenda').className='du-nav-btn'+(v==='agenda'?' on':'');
}}

if({_json.dumps(tab == 'deudas')}) duLoad();

/* ── Tema claro / oscuro ─────────────────────────────────────────── */
(function(){{
  var saved=localStorage.getItem('theme');
  if(saved==='light')document.body.classList.add('light');
  var th=document.getElementById('tt-thumb-ico');
  if(th)th.innerHTML=document.body.classList.contains('light')?'&#9728;&#65039;':'&#127769;';
}})();
function toggleTheme(){{
  var isLight=document.body.classList.toggle('light');
  localStorage.setItem('theme',isLight?'light':'dark');
  var th=document.getElementById('tt-thumb-ico');
  if(th)th.innerHTML=isLight?'&#9728;&#65039;':'&#127769;';
}}

/* ── Twemoji — emojis modernos ── */
(function(){{
  function parseTw(root){{
    if(!window.twemoji)return;
    twemoji.parse(root||document.body);
  }}
  if(document.readyState==='loading'){{
    document.addEventListener('DOMContentLoaded',function(){{parseTw();}});
  }}else{{
    parseTw();
  }}
  if(window.MutationObserver){{
    new MutationObserver(function(muts){{
      muts.forEach(function(m){{
        m.addedNodes.forEach(function(n){{
          if(n.nodeType===1&&!n.querySelector('img.emoji'))parseTw(n);
        }});
      }});
    }}).observe(document.body,{{childList:true,subtree:true}});
  }}
}})();

/* ── Ripple táctil (Material Design) ── */
(function(){{
  function clr(el){{
    var cn=(el.className||'').toString();
    if(/cobrar|csv-ok|debt-reg|abono-add|ac-save/.test(cn))return'rgba(0,210,128,.35)';
    if(/del-btn|dev-del|ac-del|no-btn/.test(cn))return'rgba(220,80,96,.35)';
    return'rgba(176,96,255,.30)';
  }}
  function ripple(e,el){{
    if(!el.animate)return;
    el.style.overflow='hidden';
    var t=e.touches?e.touches[0]:e;
    var r=el.getBoundingClientRect();
    var rx=t.clientX-r.left, ry=t.clientY-r.top;
    var d=Math.min(r.height*2,80);
    var sp=document.createElement('span');
    sp.style.cssText='position:absolute;pointer-events:none;border-radius:50%;z-index:8;'+
      'width:'+d+'px;height:'+d+'px;background:'+clr(el)+';'+
      'left:'+(rx-d/2)+'px;top:'+(ry-d/2)+'px';
    el.appendChild(sp);
    var a=sp.animate([
      {{transform:'scale(0)',opacity:.85}},
      {{transform:'scale(1)',opacity:0}}
    ],{{duration:380,easing:'cubic-bezier(0,0,.2,1)',fill:'forwards'}});
    a.onfinish=function(){{sp.remove();}};
  }}
  var SEL='button,.tab,.call-card,.du-card,.day-hdr,.csv-day-chip,.du-nav-btn,.rbtn,.ac-toggle,.du-ag-item,.agenda-card,.ver-mas-btn';
  document.addEventListener('touchstart',function(e){{
    var el=e.target.closest(SEL);
    if(el&&!el.disabled)ripple(e,el);
  }},{{passive:true}});
  document.addEventListener('mousedown',function(e){{
    if(e.button!==0)return;
    var el=e.target.closest(SEL);
    if(el&&!el.disabled)ripple(e,el);
  }});
}})();

/* ── QR Modal para vincular dispositivos ── */
function showDeviceQR(code){{
  var url='http://79.110.49.170:9090/link?code='+encodeURIComponent(code);
  document.getElementById('qr-modal-code').textContent=code;
  var container=document.getElementById('qr-container');
  container.innerHTML='';
  if(window.QRCode){{
    new QRCode(container,{{text:url,width:200,height:200,colorDark:'#000000',colorLight:'#ffffff'}});
    document.getElementById('qr-modal').style.display='flex';
  }}else{{
    container.textContent='QR no disponible';
    document.getElementById('qr-modal').style.display='flex';
  }}
}}

/* ── Auto-logout por inactividad (30 min) ── */
(function(){{
  const INACTIVITY_MS = 30 * 60 * 1000;
  let _lastAct = Date.now();
  ['mousemove','keydown','click','touchstart','scroll'].forEach(function(ev){{
    document.addEventListener(ev, function(){{ _lastAct = Date.now(); }}, {{passive:true}});
  }});
  setInterval(function(){{
    if(Date.now() - _lastAct > INACTIVITY_MS){{
      window.location.href = '/admin-logout';
    }}
  }}, 60000);
}})();

/* ══════════════════════════════════════════════
   1. COUNT-UP — badge de llamadas en header
   ══════════════════════════════════════════════ */
(function(){{
  var badge=document.getElementById('main-badge');
  if(!badge)return;
  var target=parseInt(badge.getAttribute('data-target')||'0',10);
  if(!target){{badge.textContent=target+' llamadas';return;}}
  var start=0,dur=1200,startTime=null;
  function easeOut(t){{return 1-Math.pow(1-t,3);}}
  function step(ts){{
    if(!startTime)startTime=ts;
    var pct=Math.min((ts-startTime)/dur,1);
    var cur=Math.round(easeOut(pct)*target);
    badge.textContent=cur.toLocaleString('es-ES')+' llamadas';
    if(pct<1)requestAnimationFrame(step);
  }}
  requestAnimationFrame(step);
}})();

/* ══════════════════════════════════════════════
   3. RIPPLE EFFECT — click en botones .dv-btn
   ══════════════════════════════════════════════ */
document.addEventListener('click',function(e){{
  var btn=e.target.closest('.dv-btn');
  if(!btn)return;
  var r=document.createElement('span');
  r.className='rpl';
  var rect=btn.getBoundingClientRect();
  var size=Math.max(rect.width,rect.height)*1.6;
  r.style.cssText='width:'+size+'px;height:'+size+'px;'
    +'left:'+(e.clientX-rect.left-size/2)+'px;'
    +'top:'+(e.clientY-rect.top-size/2)+'px;';
  btn.appendChild(r);
  setTimeout(function(){{if(r.parentNode)r.parentNode.removeChild(r);}},600);
}});

/* ══════════════════════════════════════════════
   6. TIMESTAMPS RELATIVOS EN VIVO
   ══════════════════════════════════════════════ */
(function(){{
  function _tsToAgo(raw){{
    if(!raw)return'';
    var s=raw.substring(0,19).replace('T',' ');
    var d;
    /* Detectar formato dd/mm/yyyy o yyyy-mm-dd */
    if(s.length>=10&&s[4]==='-'){{
      d=new Date(s.replace(' ','T'));
    }}else{{
      /* dd/mm/yyyy HH:MM:SS → yyyy-mm-dd */
      var p=s.split(' ');
      var dm=p[0].split('/');
      d=new Date(dm[2]+'-'+dm[1]+'-'+dm[0]+'T'+(p[1]||'00:00:00'));
    }}
    if(isNaN(d))return'';
    var sec=(Date.now()-d.getTime())/1000;
    if(sec<60)return'ahora';
    if(sec<3600)return'hace '+Math.floor(sec/60)+'m';
    if(sec<86400)return'hace '+Math.floor(sec/3600)+'h';
    return'hace '+Math.floor(sec/86400)+'d';
  }}
  function _refreshTs(){{
    document.querySelectorAll('.dv-stat-last[data-ts]').forEach(function(el){{
      var ago=_tsToAgo(el.getAttribute('data-ts'));
      if(ago&&el.textContent!==ago)el.textContent=ago;
    }});
  }}
  _refreshTs();
  setInterval(_refreshTs,60000);
}})();

</script>

<div id="qr-modal" style="display:none;position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:9999;align-items:center;justify-content:center;flex-direction:column">
  <div style="background:#1A0E2E;border:1px solid rgba(144,64,240,.5);border-radius:18px;padding:28px 32px;text-align:center;max-width:300px">
    <div style="font-size:13px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;color:#9070C0;margin-bottom:6px">Vincular dispositivo</div>
    <div style="font-size:22px;font-weight:900;color:#C880FF;letter-spacing:3px;margin-bottom:18px" id="qr-modal-code"></div>
    <div style="background:#fff;border-radius:10px;padding:10px;display:inline-block">
      <div id="qr-container"></div>
    </div>
    <div style="font-size:11px;color:#6050A0;margin-top:14px">Abre AutoCall &#x2192; escanea este QR para vincular</div>
    <button onclick="document.getElementById('qr-modal').style.display='none'"
      style="margin-top:16px;padding:9px 28px;border-radius:12px;background:rgba(144,64,240,.2);color:#B060FF;border:1px solid rgba(144,64,240,.35);cursor:pointer;font-size:14px;font-weight:600">Cerrar</button>
  </div>
</div>

</body></html>""")

# ── SSE — push en tiempo real al navegador ────────────────────────────────────

@app.get("/admin-events")
async def admin_events(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    queue: asyncio.Queue = asyncio.Queue()
    sse_queues.add(queue)
    async def stream():
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=25)
                    yield msg
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            sse_queues.discard(queue)
    return StreamingResponse(stream(), media_type="text/event-stream",
        headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no","Connection":"keep-alive"})

# ── JSON de llamadas para auto-refresh del historial ──────────────────────────

@app.websocket("/ws/live")
async def ws_live(websocket: WebSocket):
    """WebSocket: empuja stats al instante cuando llega una llamada. Sin timers, sin polling."""
    await websocket.accept()
    queue: asyncio.Queue = asyncio.Queue()
    notify_queues.add(queue)

    def get_live():
        now_sp       = datetime.now(SPAIN_TZ).replace(tzinfo=None)
        today_dt     = now_sp.replace(hour=0, minute=0, second=0, microsecond=0)
        yesterday_dt = today_dt - timedelta(days=1)
        week_cutoff  = today_dt - timedelta(days=6)
        today_p      = today_dt.strftime("%Y-%m-%d")
        yest_p       = yesterday_dt.strftime("%Y-%m-%d")
        with db() as c:
            total     = c.execute("SELECT COUNT(*) FROM calls").fetchone()[0]
            g_today   = c.execute("SELECT COUNT(*) FROM calls WHERE ts LIKE ?", (today_p+"%",)).fetchone()[0]
            g_yest    = c.execute("SELECT COUNT(*) FROM calls WHERE ts LIKE ?", (yest_p+"%",)).fetchone()[0]
            all_days  = c.execute("SELECT substr(ts,1,10) AS day FROM calls").fetchall()
        g_week = sum(1 for r in all_days if _safe_parse(r["day"]) is not None
                     and _safe_parse(r["day"]) >= week_cutoff)
        return {"type":"update","total":total,"today":g_today,"yesterday":g_yest,"week":g_week}

    try:
        # Enviar estado inicial al conectar
        await websocket.send_json(get_live())
        while True:
            try:
                await asyncio.wait_for(queue.get(), timeout=25)
                await websocket.send_json(get_live())
            except asyncio.TimeoutError:
                await websocket.send_json({"type":"ping"})
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        notify_queues.discard(queue)

@app.get("/admin-notify")
async def admin_notify(since: int = 0):
    """Long poll público: el servidor espera hasta que llega una llamada nueva y responde al instante."""
    def get_counts():
        now_sp       = datetime.now(SPAIN_TZ).replace(tzinfo=None)
        today_dt     = now_sp.replace(hour=0, minute=0, second=0, microsecond=0)
        yesterday_dt = today_dt - timedelta(days=1)
        week_cutoff  = today_dt - timedelta(days=6)
        with db() as c:
            latest   = c.execute("SELECT MAX(id) FROM calls").fetchone()[0] or 0
            total    = c.execute("SELECT COUNT(*) FROM calls").fetchone()[0]
            g_today  = c.execute("SELECT COUNT(*) FROM calls WHERE ts LIKE ?",
                                  (today_dt.strftime("%Y-%m-%d") + "%",)).fetchone()[0]
            g_yest   = c.execute("SELECT COUNT(*) FROM calls WHERE ts LIKE ?",
                                  (yesterday_dt.strftime("%Y-%m-%d") + "%",)).fetchone()[0]
            all_days = c.execute("SELECT substr(ts,1,10) AS day FROM calls").fetchall()
        g_week = sum(1 for r in all_days if _safe_parse(r["day"]) is not None
                     and _safe_parse(r["day"]) >= week_cutoff)
        return {"id": latest, "total": total, "today": g_today,
                "yesterday": g_yest, "week": g_week, "updated": latest > since}

    # Respuesta inmediata si ya hay llamadas nuevas
    result = get_counts()
    if result["updated"]:
        return result

    # Esperar hasta 20s a que llegue una llamada nueva
    q: asyncio.Queue = asyncio.Queue()
    notify_queues.add(q)
    try:
        await asyncio.wait_for(q.get(), timeout=20)
    except asyncio.TimeoutError:
        pass
    finally:
        notify_queues.discard(q)
    return get_counts()

def _safe_parse(day_str: str):
    try:
        return datetime.strptime(day_str, "%Y-%m-%d")
    except Exception:
        return None

@app.get("/admin-live")
def admin_live(request: Request):
    """Endpoint ultraligero para polling de 1s — contadores públicos sin datos sensibles."""
    now_sp      = datetime.now(SPAIN_TZ).replace(tzinfo=None)
    today_dt    = now_sp.replace(hour=0, minute=0, second=0, microsecond=0)
    yesterday_dt = today_dt - timedelta(days=1)
    week_cutoff  = today_dt - timedelta(days=6)
    today_prefix = today_dt.strftime("%Y-%m-%d")
    yest_prefix  = yesterday_dt.strftime("%Y-%m-%d")
    with db() as c:
        total      = c.execute("SELECT COUNT(*) FROM calls").fetchone()[0]
        g_today    = c.execute("SELECT COUNT(*) FROM calls WHERE ts LIKE ?", (today_prefix + "%",)).fetchone()[0]
        g_yesterday= c.execute("SELECT COUNT(*) FROM calls WHERE ts LIKE ?", (yest_prefix + "%",)).fetchone()[0]
        all_days   = c.execute("SELECT substr(ts,1,10) AS day FROM calls").fetchall()
    g_week = 0
    for r in all_days:
        try:
            if datetime.strptime(r["day"], "%Y-%m-%d") >= week_cutoff:
                g_week += 1
        except Exception:
            pass
    return {"total": total, "today": g_today, "yesterday": g_yesterday, "week": g_week}

@app.get("/admin-calls-json")
def admin_calls_json(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    with db() as c:
        calls   = c.execute("SELECT id,ts,number,code,duration,note FROM calls ORDER BY id DESC").fetchall()
        devices = c.execute("SELECT code,name FROM devices ORDER BY code").fetchall()
        total   = c.execute("SELECT COUNT(*) FROM calls").fetchone()[0]
    dev_map = {r["code"]: r["name"] for r in devices}
    result = []
    now_spain    = datetime.now(SPAIN_TZ).replace(tzinfo=None).replace(hour=0, minute=0, second=0, microsecond=0)
    yesterday_sp = now_spain - timedelta(days=1)
    week_cutoff  = now_spain - timedelta(days=6)
    today_count = 0; yesterday_count = 0; week_count = 0
    for r in calls:
        dev = dev_map.get(r["code"], "") or r["code"] or "—"
        result.append({
            "id":       r["id"],
            "ts":       r["ts"],
            "number":   r["number"],
            "device":   dev,
            "duration": r["duration"] or "",
            "note":     r["note"] or "",
        })
        try:
            dt = _parse_ts(r["ts"] or "")
            if dt: dt = dt.replace(hour=0, minute=0, second=0, microsecond=0)
            if dt and dt >= now_spain:   today_count     += 1
            if dt and dt == yesterday_sp: yesterday_count += 1
            if dt and dt >= week_cutoff: week_count      += 1
        except Exception:
            pass
    return {"calls": result, "total": total, "today": today_count, "yesterday": yesterday_count, "week": week_count}


# ── Estadísticas para la gráfica ──────────────────────────────────────────────

@app.get("/admin-stats")
def admin_stats(request: Request, range: str = "7d"):
    if not is_auth(request):
        raise HTTPException(401)
    period = range
    with db() as c:
        all_rows = c.execute(
            "SELECT substr(ts,1,10) AS day FROM calls"
        ).fetchall()

    day_counts: dict = defaultdict(int)
    for r in all_rows:
        try:
            dt = datetime.strptime(r["day"], "%Y-%m-%d")
            day_counts[dt] += 1
        except Exception:
            pass

    total_all   = sum(day_counts.values())
    now_spain   = datetime.now(SPAIN_TZ).replace(tzinfo=None).replace(hour=0, minute=0, second=0, microsecond=0)
    week_ago    = now_spain - timedelta(days=6)
    today_count = day_counts.get(now_spain, 0)
    week_count  = sum(cnt for dt, cnt in day_counts.items() if dt >= week_ago)

    if period == "7d":
        cutoff = now_spain - timedelta(days=6)
        labels = [(cutoff + timedelta(days=i)).strftime("%d/%m/%Y") for i in [0,1,2,3,4,5,6]]
        data   = [day_counts.get(cutoff + timedelta(days=i), 0) for i in [0,1,2,3,4,5,6]]
    elif period in ("3m", "6m"):
        _MESES = ["","Ene","Feb","Mar","Abr","May","Jun","Jul","Ago","Sep","Oct","Nov","Dic"]
        month_counts: dict = defaultdict(int)
        for dt, cnt in day_counts.items():
            month_counts[(dt.year, dt.month)] += cnt
        offsets = [2,1,0] if period == "3m" else [5,4,3,2,1,0]
        labels, data = [], []
        for i in offsets:
            m = now_spain.month - i
            y = now_spain.year
            while m <= 0:
                m += 12; y -= 1
            labels.append(_MESES[m])
            data.append(month_counts.get((y, m), 0))
    else:
        labels, data = [], []

    return {
        "labels": labels,
        "data":   data,
        "stats":  {"total": total_all, "today": today_count, "week": week_count},
    }

# ── Guardar duración / nota de llamada ─────────────────────────────────────────

@app.post("/admin-save")
async def admin_save(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body = await request.json()
    id_  = int(body.get("id", 0))
    if id_ <= 0:
        raise HTTPException(400)
    updates, params = [], []
    for field in ("duration", "note"):
        if field in body:
            updates.append(f"{field}=?")
            params.append(str(body[field]).strip())
    # soporta también el formato antiguo {field, value} por compatibilidad
    if not updates:
        field = str(body.get("field", ""))
        value = str(body.get("value", "")).strip()
        if field not in ("duration", "note"):
            raise HTTPException(400)
        updates.append(f"{field}=?")
        params.append(value)
    params.append(id_)
    with db() as c:
        c.execute(f"UPDATE calls SET {', '.join(updates)} WHERE id=?", params)
    return {"ok": True}

# ── Renombrar código de dispositivo (actualiza calls + devices) ───────────────

@app.post("/admin-rename-code")
async def admin_rename_code(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body     = await request.json()
    old_code = str(body.get("old_code", "")).strip().upper()
    new_code = str(body.get("new_code", "")).strip().upper()
    if not old_code or len(new_code) < 4:
        raise HTTPException(400, "El código debe tener al menos 4 caracteres")
    if old_code == new_code:
        return {"ok": True}
    try:
        conn = db()
        old_row = conn.execute("SELECT name FROM devices WHERE code=?", (old_code,)).fetchone()
        old_name = old_row["name"] if old_row else ""
        exists = conn.execute("SELECT 1 FROM devices WHERE code=?", (new_code,)).fetchone()
        if exists:
            conn.close()
            raise HTTPException(409, f"El código '{new_code}' ya existe. Elige otro.")
        conn.execute("UPDATE calls SET code=? WHERE code=?", (new_code, old_code))
        # Preservar UUID al renombrar
        old_uuid = conn.execute("SELECT uuid FROM devices WHERE code=?", (old_code,)).fetchone()
        old_uuid_val = old_uuid["uuid"] if old_uuid and old_uuid["uuid"] else None
        conn.execute("INSERT OR REPLACE INTO devices(code,name,uuid) VALUES(?,?,?)",
                     (new_code, old_name, old_uuid_val))
        conn.execute("DELETE FROM devices WHERE code=?", (old_code,))
        conn.commit()
        conn.close()
        # Notificar al Device B conectado en tiempo real
        for q in list(call_queues.get(old_code, [])):
            try:
                q.put_nowait({"type": "code_changed", "new_code": new_code})
            except Exception:
                pass
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(500, str(e))
    return {"ok": True}

# ── Guardar nombre de dispositivo ──────────────────────────────────────────────

@app.post("/admin-device")
async def admin_device(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body = await request.json()
    code = str(body.get("code","")).strip()
    name = str(body.get("name","")).strip()
    if not code:
        raise HTTPException(400)
    with db() as c:
        c.execute("INSERT INTO devices(code,name) VALUES(?,?) ON CONFLICT(code) DO UPDATE SET name=?",
                  (code, name, name))
    return {"ok": True}

# ── Crear nuevo código de dispositivo ─────────────────────────────────────────

@app.post("/admin-device-create")
async def admin_device_create(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body = await request.json()
    code = str(body.get("code", "")).strip().upper()
    name = str(body.get("name", "")).strip()
    if len(code) < 2:
        raise HTTPException(400, "El código debe tener al menos 2 caracteres")
    with db() as c:
        exists = c.execute("SELECT 1 FROM devices WHERE code=?", (code,)).fetchone()
        if exists:
            raise HTTPException(409, f"El código '{code}' ya existe")
        c.execute("INSERT INTO devices(code,name) VALUES(?,?)", (code, name))
    return {"ok": True}

# ── Eliminar dispositivo ───────────────────────────────────────────────────────

@app.post("/admin-device-delete")
async def admin_device_delete(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body = await request.json()
    code = str(body.get("code", "")).strip().upper()
    if not code:
        raise HTTPException(400)
    with db() as c:
        c.execute("DELETE FROM devices WHERE code=?", (code,))
    return {"ok": True}

# ── Exportar historial como CSV ───────────────────────────────────────────────

@app.get("/admin-csv-devices")
def admin_csv_devices(request: Request):
    if not is_auth(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    with db() as c:
        rows = c.execute("SELECT code, name FROM devices ORDER BY name").fetchall()
    return JSONResponse({"devices": [{"code": r["code"], "name": r["name"] or r["code"]} for r in rows]})

@app.get("/admin-csv-dates")
def admin_csv_dates(request: Request, device: str = ""):
    if not is_auth(request):
        return JSONResponse({"error": "unauthorized"}, status_code=401)
    with db() as c:
        if device:
            rows = c.execute(
                "SELECT DISTINCT substr(ts,1,10) as day FROM calls "
                "WHERE ts IS NOT NULL AND ts != '' AND code = ?",
                (device,)
            ).fetchall()
        else:
            rows = c.execute(
                "SELECT DISTINCT substr(ts,1,10) as day FROM calls "
                "WHERE ts IS NOT NULL AND ts != ''"
            ).fetchall()
    seen = set()
    days_raw = []
    for r in rows:
        d = r["day"]
        if d and len(d) == 10 and d not in seen:
            seen.add(d)
            days_raw.append(d)
    def _sort_key(d):
        # ISO yyyy-mm-dd sorts lexicographically = chronologically
        return d
    days_raw.sort(key=_sort_key, reverse=True)
    return JSONResponse({"days": days_raw})

@app.get("/admin-export-csv")
def admin_export_csv(request: Request, date: str = "", fields: str = "full", device: str = ""):
    if not is_auth(request):
        return RedirectResponse("/admin-panel", status_code=303)
    date_prefix = ""
    if date and len(date) == 10:
        try:
            # date is ISO yyyy-mm-dd; ts is now stored in ISO format
            date_prefix = date
        except Exception:
            date_prefix = ""
    with db() as c:
        base_q = "SELECT id,ts,number,code,duration,note FROM calls"
        params = []
        where_clauses = []
        if date_prefix:
            where_clauses.append("ts LIKE ?")
            params.append(f"{date_prefix}%")
        if device:
            where_clauses.append("code = ?")
            params.append(device)
        if where_clauses:
            base_q += " WHERE " + " AND ".join(where_clauses)
        base_q += " ORDER BY id DESC"
        calls = c.execute(base_q, params).fetchall()
        devices = c.execute("SELECT code,name FROM devices").fetchall()
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";", quoting=csv.QUOTE_ALL)
    dev_suffix = f"_{device}" if device else ""
    if date_prefix:
        filename_base = f"autocall_{date.replace('-', '')}{dev_suffix}"
    else:
        filename_base = f"autocall_{datetime.now(SPAIN_TZ).strftime('%Y%m%d_%H%M')}{dev_suffix}"
    def _dur_secs(raw):
        if not raw:
            return 0
        p = raw.strip().split(":")
        try:
            if len(p) == 2:
                return int(p[0]) * 60 + int(p[1])
            if len(p) == 3:
                return int(p[0]) * 3600 + int(p[1]) * 60 + int(p[2])
        except Exception:
            pass
        return 0
    if fields == "numbers":
        seen = set()
        for r in calls:
            n = (r["number"] or "").strip()
            if n and n not in seen:
                seen.add(n)
                buf.write(n + "\n")
        filename = f"{filename_base}_numeros.csv"
    elif fields == "answered":
        seen = set()
        for r in calls:
            n = (r["number"] or "").strip()
            d = (r["duration"] or "").strip()
            if n and _dur_secs(d) >= 7:
                if n not in seen:
                    seen.add(n)
                    buf.write(n + "\n")
        filename = f"{filename_base}_contestadas.csv"
    elif fields == "noresponse":
        seen = set()
        for r in calls:
            n = (r["number"] or "").strip()
            d = (r["duration"] or "").strip()
            if n and _dur_secs(d) < 7:
                if n not in seen:
                    seen.add(n)
                    buf.write(n + "\n")
        filename = f"{filename_base}_sin_respuesta.csv"
    else:
        dev_map = {r["code"]: r["name"] for r in devices}
        # QUOTE_ALL: fuerza comillas → Excel no convierte +34... en notación científica
        # delimiter ";": separador estándar en Excel con configuración regional española
        w.writerow(["ID", "Fecha/Hora", "Número", "Dispositivo", "Código", "Duración", "Nota"])
        for r in calls:
            w.writerow([
                r["id"],
                r["ts"] or "",
                r["number"] or "",
                dev_map.get(r["code"], "") or r["code"] or "",
                r["code"] or "",
                r["duration"] or "",
                r["note"] or "",
            ])
        filename = f"{filename_base}.csv"
    return Response(
        content=buf.getvalue().encode("utf-8-sig"),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )

# ── Login / Logout ─────────────────────────────────────────────────────────────

@app.post("/admin-login")
async def admin_login(username: str = Form(""), password: str = Form("")):
    if username == ADMIN_USER and password == ADMIN_PASS:
        token = new_session()
        resp  = RedirectResponse("/admin-panel", status_code=303)
        resp.set_cookie(COOKIE, token, max_age=SESSION_TTL, httponly=True, samesite="lax")
        return resp
    return HTMLResponse(login_page("Usuario o contrase&#241;a incorrectos"), status_code=401)

# ── Fichas de clientes ────────────────────────────────────────────────────────

@app.get("/clients")
async def get_clients(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    with db() as c:
        rows = c.execute("""
            SELECT cl.id, cl.name, cl.phone, cl.notes, cl.created_at,
                   cl.next_payment_date, cl.next_payment_amount, cl.next_payment_note,
                   cl.total_debt, cl.payment_day,
                   COUNT(a.id) as cobros_count,
                   COALESCE(SUM(CASE WHEN a.status='pendiente' THEN CAST(a.amount AS REAL) ELSE 0 END),0) as total_pend,
                   COALESCE(SUM(CASE WHEN a.status='cobrado'   THEN CAST(a.amount AS REAL) ELSE 0 END),0) as total_paid,
                   COALESCE((SELECT SUM(ab.amount) FROM abonos ab WHERE ab.client_id=cl.id),0) as total_abonado
            FROM clients cl
            LEFT JOIN accounting a ON a.client_id=cl.id
            GROUP BY cl.id ORDER BY cl.id DESC
        """).fetchall()
    return [dict(r) for r in rows]

@app.post("/client-add")
async def client_add(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body       = await request.json()
    name       = str(body.get("name","")).strip()
    if not name:
        raise HTTPException(400, "Nombre requerido")
    phone      = str(body.get("phone","")).strip()
    notes      = str(body.get("notes","")).strip()
    total_debt = float(body.get("total_debt", 0) or 0)
    payment_day= int(body.get("payment_day", 0) or 0)
    if payment_day < 0 or payment_day > 31: payment_day = 0
    now        = datetime.now(SPAIN_TZ).strftime("%d/%m/%Y %H:%M:%S")
    with db() as c:
        cur    = c.execute(
            "INSERT INTO clients(name,phone,notes,created_at,total_debt,payment_day) VALUES(?,?,?,?,?,?)",
            (name, phone, notes, now, total_debt, payment_day))
        new_id = cur.lastrowid
    return {"ok": True, "id": new_id}

@app.post("/client-edit")
async def client_edit(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body        = await request.json()
    id_         = int(body.get("id", 0))
    name        = str(body.get("name","")).strip()
    if not id_ or not name:
        raise HTTPException(400)
    phone       = str(body.get("phone","")).strip()
    notes       = str(body.get("notes","")).strip()
    total_debt  = float(body.get("total_debt", 0) or 0)
    payment_day = int(body.get("payment_day", 0) or 0)
    if payment_day < 0 or payment_day > 31: payment_day = 0
    with db() as c:
        c.execute("UPDATE clients SET name=?,phone=?,notes=?,total_debt=?,payment_day=? WHERE id=?",
                  (name, phone, notes, total_debt, payment_day, id_))
    return {"ok": True}


@app.post("/client-delete")
async def client_delete(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body = await request.json()
    id_  = int(body.get("id", 0))
    if not id_:
        raise HTTPException(400)
    with db() as c:
        c.execute("UPDATE accounting SET client_id=NULL WHERE client_id=?", (id_,))
        c.execute("DELETE FROM abonos WHERE client_id=?", (id_,))
        c.execute("DELETE FROM clients WHERE id=?", (id_,))
    return {"ok": True}

@app.post("/client-schedule")
async def client_schedule(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body   = await request.json()
    id_    = int(body.get("id", 0))
    if not id_:
        raise HTTPException(400)
    date_  = str(body.get("date",   "")).strip()
    amount = float(body.get("amount", 0) or 0)
    note_  = str(body.get("note",   "")).strip()
    with db() as c:
        c.execute(
            "UPDATE clients SET next_payment_date=?,next_payment_amount=?,next_payment_note=? WHERE id=?",
            (date_, amount, note_, id_)
        )
    return {"ok": True}


@app.get("/client-abonos")
async def client_abonos(request: Request, id: int = 0):
    if not is_auth(request):
        raise HTTPException(401)
    if not id:
        raise HTTPException(400)
    with db() as c:
        rows = c.execute(
            "SELECT id,client_id,amount,note,created_at FROM abonos WHERE client_id=? ORDER BY id DESC",
            (id,)
        ).fetchall()
    return [dict(r) for r in rows]

@app.post("/abono-add")
async def abono_add(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body       = await request.json()
    client_id  = int(body.get("client_id", 0))
    amount     = float(body.get("amount", 0))
    note       = str(body.get("note", "")).strip()
    if not client_id or amount <= 0:
        raise HTTPException(400)
    now = datetime.now(SPAIN_TZ).strftime("%d/%m/%Y %H:%M:%S")
    with db() as c:
        c.execute(
            "INSERT INTO abonos(client_id,amount,note,created_at) VALUES(?,?,?,?)",
            (client_id, amount, note, now)
        )
        c.commit()
    return {"ok": True}

@app.post("/abono-delete")
async def abono_delete(request: Request):
    if not is_auth(request):
        raise HTTPException(401)
    body = await request.json()
    id_  = int(body.get("id", 0))
    if not id_:
        raise HTTPException(400)
    with db() as c:
        c.execute("DELETE FROM abonos WHERE id=?", (id_,))
        c.commit()
    return {"ok": True}

@app.post("/tg-send")
async def tg_send_proxy(request: Request):
    import urllib.request as _ur, urllib.error as _ue
    body    = await request.json()
    token   = str(body.get("token",   "")).strip()
    chat_id = str(body.get("chat_id", "")).strip()
    text    = str(body.get("text",    "")).strip()[:4096]
    if not token or not chat_id or not text:
        return JSONResponse({"ok": False, "error": "missing fields"})
    payload = _json.dumps({"chat_id": chat_id, "text": text}).encode()
    req = _ur.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=payload, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with _ur.urlopen(req, timeout=15) as resp:
            resp.read()
        return {"ok": True}
    except _ue.HTTPError as e:
        err = e.read().decode()[:300]
        return JSONResponse({"ok": False, "error": f"HTTP {e.code}: {err}"})
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)})

@app.get("/admin-auto-login")
def admin_auto_login(key: str = "", tab: str = "historial"):
    # Auto-login eliminado por seguridad — redirigir siempre al formulario
    return RedirectResponse(f"/admin-panel?tab={tab}", status_code=303)

@app.get("/historial-preview")
async def historial_preview():
    from fastapi.responses import FileResponse
    return FileResponse("C:/apk-server/historial-preview.html", media_type="text/html")

@app.get("/admin-logout")
def admin_logout(request: Request):
    token = request.cookies.get(COOKIE, "")
    with db() as c:
        c.execute("DELETE FROM sessions WHERE token=?", (token,))
    resp = RedirectResponse("/admin-panel", status_code=303)
    resp.delete_cookie(COOKIE)
    return resp

# ── Fallback archivos estáticos ────────────────────────────────────────────────

@app.get("/{file_path:path}")
def serve_static(file_path: str):
    return stream_file(ROOT / file_path)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=9090, log_level="warning")
