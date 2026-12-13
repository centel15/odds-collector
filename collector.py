"""Captura de cuotas de la NBA con The Odds API, guardadas en SQLite (data/odds.sqlite).

Uso:
    python collector.py snap --kind morning   # captura puntual
    python collector.py close                 # solo llama a la API si un partido
                                                              # empieza pronto y aún no se capturó
    python collector.py status

Presupuesto: el coste de cada llamada es (nº de mercados) x (nº de regiones). Por defecto solo
h2h (ganador) y hasta 10 casas = 1 crédito por llamada. Se frena sola si quedan pocos créditos.
"""
import argparse
import os
import sqlite3
from datetime import datetime, timedelta, timezone

from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent
DB_PATH = ROOT / "data" / "odds.sqlite"
URL = "https://api.the-odds-api.com/v4/sports/basketball_nba/odds"
RESERVE = 40  # créditos que nunca se tocan
# Hasta 10 casas = 1 crédito por llamada (11-20 = 2 créditos...). Referencias: pinnacle y bolsas
# (betfair_ex_eu, matchbook). Para añadir casas edita esta lista (ojo: >10 casas cuesta más).
DEFAULT_BOOKMAKERS = ("pinnacle,betfair_ex_eu,matchbook,bwin_de,sport888,"
                      "williamhill,betsson,marathonbet,coolbet,unibet_nl")

SCHEMA = """
CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
    taken_at_utc TEXT NOT NULL, kind TEXT NOT NULL, regions TEXT, markets TEXT,
    credits_remaining INTEGER, credits_last INTEGER);
CREATE TABLE IF NOT EXISTS odds (
    snapshot_id INTEGER NOT NULL, event_id TEXT NOT NULL, commence_utc TEXT NOT NULL,
    home_team TEXT, away_team TEXT, bookmaker TEXT NOT NULL, market TEXT NOT NULL,
    outcome TEXT NOT NULL, price REAL NOT NULL, point REAL,
    FOREIGN KEY(snapshot_id) REFERENCES snapshots(snapshot_id));
CREATE INDEX IF NOT EXISTS idx_odds_event ON odds(event_id, snapshot_id);
CREATE TABLE IF NOT EXISTS closed_events (event_id TEXT PRIMARY KEY, snapshot_id INTEGER);
"""


def load_env(path: Path = ROOT / ".env") -> None:
    """Lector mínimo de .env (solo para uso local; en GitHub la clave viene del secreto)."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def connect(path=DB_PATH) -> sqlite3.Connection:
    path = str(path)
    if path != ":memory:":
        os.makedirs(os.path.dirname(path), exist_ok=True)
    conn = sqlite3.connect(path)
    conn.executescript(SCHEMA)
    return conn


def parse_events(events: list[dict], snapshot_id: int) -> list[tuple]:
    rows = []
    for ev in events:
        for bk in ev.get("bookmakers", []):
            for mk in bk.get("markets", []):
                for oc in mk.get("outcomes", []):
                    rows.append((snapshot_id, ev["id"], ev["commence_time"], ev.get("home_team"),
                                 ev.get("away_team"), bk["key"], mk["key"], oc["name"],
                                 float(oc["price"]), oc.get("point")))
    return rows


def build_params(key: str, regions: str, markets: str, bookmakers: str = "") -> dict:
    p = {"apiKey": key, "markets": markets, "oddsFormat": "decimal", "dateFormat": "iso"}
    if bookmakers:
        p["bookmakers"] = bookmakers        # tiene prioridad sobre regions
    else:
        p["regions"] = regions
    return p


def fetch_odds(key: str, regions: str, markets: str, bookmakers: str = ""):
    r = requests.get(URL, params=build_params(key, regions, markets, bookmakers), timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:200].replace(key, '***')}")
    h = r.headers
    to_int = lambda v: int(float(v)) if v not in (None, "") else None
    return r.json(), to_int(h.get("x-requests-remaining")), to_int(h.get("x-requests-last"))


def last_known_credits(conn):
    row = conn.execute("SELECT credits_remaining FROM snapshots WHERE credits_remaining IS NOT NULL "
                       "ORDER BY snapshot_id DESC LIMIT 1").fetchone()
    return row[0] if row else None


def take_snapshot(conn, fetch, kind: str, regions: str, markets: str, now: datetime) -> int:
    events, remaining, last = fetch()
    cur = conn.execute("INSERT INTO snapshots(taken_at_utc, kind, regions, markets, credits_remaining, "
                       "credits_last) VALUES (?,?,?,?,?,?)",
                       (now.isoformat(), kind, regions, markets, remaining, last))
    sid = cur.lastrowid
    conn.executemany("INSERT INTO odds VALUES (?,?,?,?,?,?,?,?,?,?)", parse_events(events, sid))
    conn.commit()
    return sid


def run_close(conn, fetch, regions: str, markets: str, now: datetime, window_min: int = 30):
    """Captura de cierre SOLO si algún partido ya conocido empieza dentro de la ventana
    y todavía no se ha capturado su cierre. Devuelve el snapshot_id o None."""
    horizon = (now + timedelta(minutes=window_min)).isoformat()
    soon = conn.execute(
        "SELECT DISTINCT event_id, commence_utc FROM odds WHERE commence_utc > ? AND commence_utc <= ? "
        "AND event_id NOT IN (SELECT event_id FROM closed_events)",
        (now.isoformat().replace("+00:00", "Z"), horizon.replace("+00:00", "Z"))).fetchall()
    if not soon:
        return None
    sid = take_snapshot(conn, fetch, "close", regions, markets, now)
    conn.executemany("INSERT OR IGNORE INTO closed_events VALUES (?,?)", [(e, sid) for e, _ in soon])
    conn.commit()
    return sid


def status(conn) -> None:
    n = conn.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0]
    print(f"Capturas: {n} | créditos restantes (último dato): {last_known_credits(conn)}")
    for sid, ts, kind, last in conn.execute(
            "SELECT snapshot_id, taken_at_utc, kind, credits_last FROM snapshots ORDER BY snapshot_id DESC LIMIT 5"):
        n_ev = conn.execute("SELECT COUNT(DISTINCT event_id) FROM odds WHERE snapshot_id=?", (sid,)).fetchone()[0]
        print(f"  #{sid} {ts[:19]} {kind:8s} partidos: {n_ev} | coste: {last}")
    row = conn.execute("SELECT MAX(snapshot_id) FROM snapshots").fetchone()
    if row and row[0]:
        books = [r[0] for r in conn.execute("SELECT DISTINCT bookmaker FROM odds WHERE snapshot_id=? ORDER BY 1", (row[0],))]
        print(f"Casas en la última captura ({len(books)}): {', '.join(books)}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("command", choices=["snap", "close", "status"])
    ap.add_argument("--kind", default="morning")
    ap.add_argument("--regions", default="eu", help="solo se usa si --bookmakers va vacío")
    ap.add_argument("--bookmakers", default=DEFAULT_BOOKMAKERS,
                    help="casas separadas por comas (vacío = usar --regions)")
    ap.add_argument("--markets", default="h2h")
    ap.add_argument("--window", type=int, default=30, help="minutos antes del salto para el cierre")
    args = ap.parse_args()

    load_env()
    conn = connect()
    if args.command == "status":
        return status(conn)

    key = os.environ.get("ODDS_API_KEY", "").strip()
    if not key:
        raise SystemExit("Falta ODDS_API_KEY en el .env")
    remaining = last_known_credits(conn)
    if remaining is not None and remaining <= RESERVE:
        raise SystemExit(f"Quedan {remaining} créditos (reserva {RESERVE}): no se llama a la API.")

    now = datetime.now(timezone.utc)
    fetch = lambda: fetch_odds(key, args.regions, args.markets, args.bookmakers)
    label = f"bk:{args.bookmakers}" if args.bookmakers else args.regions
    if args.command == "snap":
        sid = take_snapshot(conn, fetch, args.kind, label, args.markets, now)
        print(f"Captura #{sid} ({args.kind}) guardada.")
    else:
        sid = run_close(conn, fetch, label, args.markets, now, args.window)
        print(f"Captura de cierre #{sid} guardada." if sid else "Nada que capturar ahora.")
    status(conn)


if __name__ == "__main__":
    main()
