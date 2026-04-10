"""
GMAT & GRE Practice Portal — Production Server
================================================
Usage (SQLite — original, zero deps):
  python server.py --ollama http://103.182.211.219:11434

Usage (PostgreSQL):
  pip install psycopg2-binary
  python server.py --ollama http://... --db-url "postgresql://user:pass@host:5432/portal"

  Or set DATABASE_URL env var:
    DATABASE_URL="postgresql://..." python server.py --ollama http://...

Handles 1000+ concurrent students via:
  - ThreadingHTTPServer  (one thread per connection, no blocking)
  - Ollama worker pool   (configurable parallelism via --workers)
  - SQLite OR PostgreSQL (auto-detected; PG preferred when --db-url is set)
  - In-memory job queue  (decouple slow Ollama from HTTP response)
"""

import argparse
import json
import os
import queue
import re
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn

BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
DB_PATH    = os.path.join(BASE_DIR, "portal.db")
INDEX_PATH = os.path.join(BASE_DIR, "index.html")

# ── Runtime config (filled after arg-parse) ──────────────────────────────────DATABASE_URL = ""   # Empty → SQLite (portal.db). Set to pg URL → PostgreSQL.
DB_BACKEND   = "sqlite"   # "sqlite" or "postgres" — set in __main__ after arg-parse


# ─────────────────────────────────────────────────────────────────────────────
# DATABASE CONNECTION  (plain functions — no class, no classmethod confusion)
# ─────────────────────────────────────────────────────────────────────────────

def db_connect():
    """Return a fresh DB connection for the active backend."""
    if DB_BACKEND == "postgres":
        import psycopg2
        conn = psycopg2.connect(DATABASE_URL)
        conn.autocommit = False
        return conn
    # SQLite default
    c = sqlite3.connect(DB_PATH, check_same_thread=False)
    c.row_factory = sqlite3.Row
    return c


def _ph(q: str) -> str:
    """Convert SQLite ? placeholders → PostgreSQL %s when needed."""
    return q.replace("?", "%s") if DB_BACKEND == "postgres" else q


def _rows(cur) -> list:
    """Fetch all rows from cursor as list of plain dicts, for either backend."""
    if DB_BACKEND == "postgres":
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]
    return [dict(r) for r in cur.fetchall()]


def _one(cur):
    """Fetch one row as a plain dict (or None)."""
    if DB_BACKEND == "postgres":
        row = cur.fetchone()
        if row is None:
            return None
        cols = [d[0] for d in cur.description]
        return dict(zip(cols, row))
    row = cur.fetchone()
    return dict(row) if row else None


def _execute(c, sql: str, params=()):
    """Execute SQL with automatic placeholder conversion."""
    if DB_BACKEND == "postgres":
        cur = c.cursor()
        cur.execute(_ph(sql), params)
        return cur
    # sqlite3 supports execute() directly on the connection
    return c.execute(sql, params)


_db_lock = threading.Lock()


# ─────────────────────────────────────────────────────────────────────────────
# SCHEMA INIT
# ─────────────────────────────────────────────────────────────────────────────

_SQLITE_DDL = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS questions (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    exam       TEXT NOT NULL, section TEXT NOT NULL, type TEXT NOT NULL,
    difficulty TEXT NOT NULL, concept TEXT, content TEXT NOT NULL,
    used_count INTEGER DEFAULT 0,
    created_at INTEGER DEFAULT (strftime('%s','now'))
);
CREATE INDEX IF NOT EXISTS idx_slot ON questions(exam, section, type, difficulty);
CREATE TABLE IF NOT EXISTS progress (
    student_id TEXT NOT NULL, exam TEXT NOT NULL, section TEXT NOT NULL,
    q_type TEXT NOT NULL, difficulty TEXT NOT NULL, concept TEXT,
    correct INTEGER NOT NULL, time_taken INTEGER,
    answered_at INTEGER DEFAULT (strftime('%s','now')),
    PRIMARY KEY (student_id, answered_at, q_type)
);
CREATE TABLE IF NOT EXISTS sessions (
    session_id TEXT PRIMARY KEY, student_id TEXT NOT NULL,
    exam TEXT NOT NULL, section TEXT NOT NULL,
    started_at INTEGER DEFAULT (strftime('%s','now')),
    ended_at INTEGER, score_est INTEGER
);
CREATE TABLE IF NOT EXISTS mock_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT, student_id TEXT NOT NULL,
    exam TEXT NOT NULL, exam_label TEXT, score TEXT, accuracy INTEGER,
    section_scores TEXT, detail TEXT,
    taken_at INTEGER DEFAULT (strftime('%s','now'))
);
CREATE INDEX IF NOT EXISTS idx_mock_student ON mock_results(student_id, taken_at DESC);
"""

_PG_DDL_STMTS = [
    """CREATE TABLE IF NOT EXISTS questions (
        id SERIAL PRIMARY KEY, exam TEXT NOT NULL, section TEXT NOT NULL,
        type TEXT NOT NULL, difficulty TEXT NOT NULL, concept TEXT,
        content TEXT NOT NULL, used_count INTEGER NOT NULL DEFAULT 0,
        created_at BIGINT NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    )""",
    "CREATE INDEX IF NOT EXISTS idx_slot ON questions(exam, section, type, difficulty)",
    """CREATE TABLE IF NOT EXISTS progress (
        student_id TEXT NOT NULL, exam TEXT NOT NULL, section TEXT NOT NULL,
        q_type TEXT NOT NULL, difficulty TEXT NOT NULL, concept TEXT,
        correct INTEGER NOT NULL, time_taken INTEGER,
        answered_at BIGINT NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT,
        PRIMARY KEY (student_id, answered_at, q_type)
    )""",
    """CREATE TABLE IF NOT EXISTS sessions (
        session_id TEXT PRIMARY KEY, student_id TEXT NOT NULL,
        exam TEXT NOT NULL, section TEXT NOT NULL,
        started_at BIGINT NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT,
        ended_at BIGINT, score_est INTEGER
    )""",
    """CREATE TABLE IF NOT EXISTS mock_results (
        id SERIAL PRIMARY KEY, student_id TEXT NOT NULL,
        exam TEXT NOT NULL, exam_label TEXT, score TEXT, accuracy INTEGER,
        section_scores TEXT, detail TEXT,
        taken_at BIGINT NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
    )""",
    "CREATE INDEX IF NOT EXISTS idx_mock_student ON mock_results(student_id, taken_at DESC)",
]


def db_init():
    if DB_BACKEND == "postgres":
        conn = db_connect()
        cur  = conn.cursor()
        for stmt in _PG_DDL_STMTS:
            cur.execute(stmt)
        conn.commit()
        cur.close()
        conn.close()
    else:
        c = db_connect()
        c.executescript(_SQLITE_DDL)
        c.commit()
        c.close()


# ─────────────────────────────────────────────────────────────────────────────
# DATABASE OPERATIONS
# ─────────────────────────────────────────────────────────────────────────────

def bank_get(exam, section, qtype, difficulty):
    with _db_lock:
        c = db_connect()
        cur = _execute(
            c,
            "SELECT * FROM questions WHERE exam=? AND section=? AND type=? AND difficulty=? "
            "AND used_count < 5 ORDER BY used_count ASC, RANDOM() LIMIT 1",
            (exam, section, qtype, difficulty)
        )
        row = _one(cur)
        if row:
            _execute(c, "UPDATE questions SET used_count=used_count+1 WHERE id=?", (row["id"],))
            c.commit()
        c.close()
        return json.loads(row["content"]) if row else None


def bank_save(exam, section, q):
    with _db_lock:
        c = db_connect()
        _execute(
            c,
            "INSERT INTO questions(exam,section,type,difficulty,concept,content) VALUES(?,?,?,?,?,?)",
            (exam, section, q.get("type","PS"), q.get("difficulty","Medium"),
             q.get("concept",""), json.dumps(q))
        )
        c.commit()
        c.close()


def bank_stats():
    with _db_lock:
        c = db_connect()
        cur = _execute(
            c,
            "SELECT exam, section, type, difficulty, COUNT(*) AS cnt "
            "FROM questions GROUP BY exam, section, type, difficulty"
        )
        result = _rows(cur)
        c.close()
        return result


def progress_save(student_id, exam, section, entry):
    with _db_lock:
        c = db_connect()
        if DB_BACKEND == "postgres":
            _execute(
                c,
                """INSERT INTO progress(student_id,exam,section,q_type,difficulty,concept,correct,time_taken)
                   VALUES(?,?,?,?,?,?,?,?)
                   ON CONFLICT (student_id, answered_at, q_type)
                   DO UPDATE SET correct=EXCLUDED.correct, time_taken=EXCLUDED.time_taken""",
                (student_id, exam, section,
                 entry.get("type","PS"), entry.get("difficulty","Medium"),
                 entry.get("concept",""), 1 if entry.get("correct") else 0,
                 entry.get("timeTaken", 0))
            )
        else:
            _execute(
                c,
                "INSERT OR REPLACE INTO progress"
                "(student_id,exam,section,q_type,difficulty,concept,correct,time_taken) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (student_id, exam, section,
                 entry.get("type","PS"), entry.get("difficulty","Medium"),
                 entry.get("concept",""), 1 if entry.get("correct") else 0,
                 entry.get("timeTaken", 0))
            )
        c.commit()
        c.close()


def progress_get(student_id):
    with _db_lock:
        c = db_connect()
        cur = _execute(
            c,
            "SELECT exam, section, q_type, difficulty, concept, correct, time_taken, answered_at "
            "FROM progress WHERE student_id=? ORDER BY answered_at DESC LIMIT 500",
            (student_id,)
        )
        result = _rows(cur)
        c.close()
        return result


def progress_stats(student_id):
    with _db_lock:
        c = db_connect()

        cur = _execute(c, "SELECT COUNT(*) FROM progress WHERE student_id=?", (student_id,))
        total = cur.fetchone()[0]

        cur = _execute(c, "SELECT COUNT(*) FROM progress WHERE student_id=? AND correct=1", (student_id,))
        correct = cur.fetchone()[0]

        cur = _execute(
            c,
            "SELECT concept, COUNT(*) AS tot, SUM(correct) AS cor FROM progress "
            "WHERE student_id=? AND concept!='' GROUP BY concept "
            "ORDER BY (1.0*SUM(correct)/COUNT(*)) ASC",
            (student_id,)
        )
        by_concept = _rows(cur)

        streak = _calc_streak(student_id, c)
        c.close()

        return {
            "total":      total,
            "correct":    correct,
            "accuracy":   round(correct / total * 100, 1) if total else 0,
            "streak":     streak,
            "by_concept": by_concept,
        }


def mock_save(student_id, result):
    with _db_lock:
        c = db_connect()
        _execute(
            c,
            "INSERT INTO mock_results(student_id,exam,exam_label,score,accuracy,section_scores,detail) "
            "VALUES(?,?,?,?,?,?,?)",
            (student_id,
             result.get("exam","GMAT"),
             result.get("examLabel",""),
             str(result.get("score","")),
             result.get("accuracy", 0),
             json.dumps(result.get("sectionScores") or result.get("greScores") or {}),
             json.dumps(result))
        )
        c.commit()
        c.close()


def mock_history(student_id, limit=10):
    with _db_lock:
        c = db_connect()
        cur = _execute(
            c,
            "SELECT exam, exam_label, score, accuracy, section_scores, taken_at "
            "FROM mock_results WHERE student_id=? ORDER BY taken_at DESC LIMIT ?",
            (student_id, limit)
        )
        rows = _rows(cur)
        c.close()
        return [
            {
                "exam":          r["exam"],
                "examLabel":     r["exam_label"],
                "score":         r["score"],
                "accuracy":      r["accuracy"],
                "sectionScores": json.loads(r["section_scores"] or "{}"),
                "date":          r["taken_at"] * 1000,
            }
            for r in rows
        ]


def _calc_streak(student_id, c):
    if DB_BACKEND == "postgres":
        cur = _execute(
            c,
            "SELECT to_char(to_timestamp(answered_at), 'YYYY-MM-DD') AS d "
            "FROM progress WHERE student_id=? GROUP BY d ORDER BY d DESC",
            (student_id,)
        )
    else:
        cur = _execute(
            c,
            "SELECT date(answered_at,'unixepoch') AS d FROM progress "
            "WHERE student_id=? GROUP BY d ORDER BY d DESC",
            (student_id,)
        )
    dates = [r["d"] if isinstance(r, dict) else r[0] for r in cur.fetchall()]
    if not dates:
        return 0
    from datetime import date, timedelta
    today  = date.today()
    streak = 0
    for ds in dates:
        d = date.fromisoformat(ds)
        if d >= today - timedelta(days=streak):
            streak += 1
        else:
            break
    return streak





# ─────────────────────────────────────────────────────────────────────────────
# OLLAMA JOB QUEUE
# ─────────────────────────────────────────────────────────────────────────────
_jobs: dict[str, dict] = {}
_job_queue: queue.Queue = queue.Queue()
_jobs_lock = threading.Lock()


def _ollama_worker():
    while True:
        job_id = _job_queue.get()
        with _jobs_lock:
            job = _jobs.get(job_id)
        if not job:
            _job_queue.task_done()
            continue
        try:
            req = urllib.request.Request(
                job["url"], data=job["body"], headers=job["headers"], method="POST"
            )
            with urllib.request.urlopen(req, timeout=180) as resp:
                result = resp.read()
                ct     = resp.headers.get("Content-Type", "application/json")
            with _jobs_lock:
                _jobs[job_id].update({"status": "done", "result": result, "ct": ct})
        except urllib.error.HTTPError as e:
            err = e.read()
            with _jobs_lock:
                _jobs[job_id].update({"status": "error", "result": err, "code": e.code})
        except Exception as e:
            with _jobs_lock:
                _jobs[job_id].update({"status": "error", "result": str(e).encode(), "code": 502})
        _job_queue.task_done()


def start_workers(n):
    for _ in range(n):
        t = threading.Thread(target=_ollama_worker, daemon=True)
        t.start()


def enqueue_ollama(url, body, headers):
    job_id = str(uuid.uuid4())
    with _jobs_lock:
        _jobs[job_id] = {"status": "queued", "url": url, "body": body,
                          "headers": headers, "created": time.time()}
    _job_queue.put(job_id)
    return job_id


def poll_job(job_id):
    with _jobs_lock:
        return dict(_jobs.get(job_id, {"status": "not_found"}))


# ─────────────────────────────────────────────────────────────────────────────
# THREADING HTTP SERVER
# ─────────────────────────────────────────────────────────────────────────────
class ThreadingHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True


# ─────────────────────────────────────────────────────────────────────────────
# REQUEST HANDLER  (unchanged from original — all routing stays the same)
# ─────────────────────────────────────────────────────────────────────────────
class Handler(BaseHTTPRequestHandler):

    def _cors(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Student-ID")

    def do_OPTIONS(self):
        self.send_response(204)
        self._cors()
        self.end_headers()

    def _body(self):
        n = int(self.headers.get("Content-Length", 0))
        return self.rfile.read(n) if n else b""

    def _json_body(self):
        try:    return json.loads(self._body())
        except: return {}

    def _send(self, code, ct, data: bytes, extra_headers=None):
        self.send_response(code)
        self.send_header("Content-Type", ct)
        self.send_header("Content-Length", str(len(data)))
        self._cors()
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        try:    self.wfile.write(data)
        except (ConnectionAbortedError, BrokenPipeError): pass

    def _json(self, code, obj):
        self._send(code, "application/json", json.dumps(obj).encode())

    def do_GET(self):
        p = self.path.split("?")[0]
        if p == "/" or p == "/index.html":  return self._serve_index()
        if p == "/favicon.ico":             return self._serve_favicon()
        if p.startswith("/api/progress"):   return self._api_progress_get()
        if p.startswith("/api/bank/stats"): return self._api_bank_stats()
        if p.startswith("/api/job/"):       return self._api_job_poll(p)
        if p == "/api/mock/history":        return self._api_mock_history()
        self.send_error(404)

    def do_POST(self):
        p = self.path.split("?")[0]
        if p == "/api/progress":            return self._api_progress_post()
        if p == "/api/bank/save":           return self._api_bank_save()
        if p.startswith("/ollama-proxy"):   return self._ollama_proxy_direct()
        if p == "/api/ollama/enqueue":      return self._ollama_enqueue()
        if p == "/api/mock/save":           return self._api_mock_save()
        self.send_error(404)

    def _serve_index(self):
        self._send(200, "text/html; charset=utf-8", INDEX_CACHE,
                   {"Cache-Control": "no-cache"})

    def _serve_favicon(self):
        ico = (b"\x00\x00\x01\x00\x01\x00\x01\x01\x00\x00\x01\x00\x18\x00"
               b"\x28\x00\x00\x00\x16\x00\x00\x00\x28\x00\x00\x00\x01\x00"
               b"\x00\x00\x02\x00\x00\x00\x01\x00\x18\x00\x00\x00\x00\x00"
               b"\x04\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"
               b"\x00\x00\x00\x00\x00\x00\xff\xff\xff\x00\x00\x00\x00\x00")
        self._send(200, "image/x-icon", ico, {"Cache-Control": "max-age=86400"})

    def _ollama_proxy_direct(self):
        qs     = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        target = qs.get("url", [""])[0]
        if not target:
            return self._json(400, {"error": "Missing ?url= parameter"})
        body = self._body()
        fwd  = {k: self.headers.get(k) for k in ("Content-Type","Authorization") if self.headers.get(k)}
        try:
            req = urllib.request.Request(target, data=body, headers=fwd, method="POST")
            with urllib.request.urlopen(req, timeout=180) as resp:
                rb = resp.read()
                ct = resp.headers.get("Content-Type", "application/json")
                self._send(resp.status, ct, rb)
        except urllib.error.HTTPError as e:
            rb = e.read()
            ct = e.headers.get("Content-Type", "application/json")
            print(f"  [proxy] Ollama returned HTTP {e.code} for {target}")
            self._send(e.code, ct, rb)
        except urllib.error.URLError as e:
            reason = str(e.reason)
            print(f"  [proxy] Cannot reach {target}: {reason}")
            self._json(502, {"error": f"Cannot reach Ollama at {target}: {reason}"})
        except Exception as e:
            print(f"  [proxy] Unexpected error proxying {target}: {e}")
            self._json(502, {"error": str(e)})

    def _ollama_enqueue(self):
        data = self._json_body()
        url  = data.get("url", "")
        body = json.dumps(data.get("body", {})).encode()
        hdrs = data.get("headers", {"Content-Type": "application/json"})
        if not url:
            return self._json(400, {"error": "Missing url"})
        job_id = enqueue_ollama(url, body, hdrs)
        self._json(202, {"job_id": job_id, "status": "queued"})

    def _api_job_poll(self, path):
        job_id = path.split("/api/job/")[-1]
        job = poll_job(job_id)
        if job["status"] == "not_found":
            return self._json(404, {"error": "Job not found"})
        if job["status"] == "queued":
            queue_pos = list(_jobs.keys()).index(job_id) if job_id in _jobs else -1
            return self._json(200, {"status": "queued", "position": queue_pos})
        if job["status"] == "done":
            try:    result = json.loads(job["result"])
            except: result = job["result"].decode(errors="replace")
            with _jobs_lock:
                _jobs.pop(job_id, None)
            return self._json(200, {"status": "done", "data": result})
        with _jobs_lock:
            _jobs.pop(job_id, None)
        return self._json(job.get("code", 502), {"error": job["result"].decode(errors="replace")})

    def _api_bank_stats(self):
        self._json(200, bank_stats())

    def _api_bank_save(self):
        data = self._json_body()
        exam    = data.get("exam", "GMAT")
        section = data.get("section", "QUANT")
        q       = data.get("question", {})
        if not q:
            return self._json(400, {"error": "Missing question"})
        bank_save(exam, section, q)
        self._json(200, {"ok": True})

    def _student_id(self):
        return self.headers.get("X-Student-ID", "anonymous")

    def _api_mock_save(self):
        sid  = self._student_id()
        data = self._json_body()
        if not data:
            return self._json(400, {"error": "Missing result"})
        mock_save(sid, data)
        self._json(200, {"ok": True})

    def _api_mock_history(self):
        sid = self._student_id()
        self._json(200, mock_history(sid))

    def _api_progress_get(self):
        sid   = self._student_id()
        qs    = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        mode  = qs.get("mode", ["history"])[0]
        if mode == "stats":
            self._json(200, progress_stats(sid))
        else:
            self._json(200, progress_get(sid))

    def _api_progress_post(self):
        sid   = self._student_id()
        data  = self._json_body()
        exam    = data.get("exam", "GMAT")
        section = data.get("section", "QUANT")
        entry   = data.get("entry", {})
        if not entry:
            return self._json(400, {"error": "Missing entry"})
        progress_save(sid, exam, section, entry)
        self._json(200, {"ok": True})

    def log_message(self, fmt, *args):
        line = fmt % args
        if not any(c in line for c in (" 200 ", " 304 ", "favicon")):
            print(f"  {self.address_string()}  {line}")


# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="GMAT & GRE Practice Portal")
    parser.add_argument("--ollama",   default=os.environ.get("OLLAMA_URL", ""),
                        metavar="URL", help="Ollama base URL")
    parser.add_argument("--port",     type=int, default=int(os.environ.get("PORT", 8080)))
    parser.add_argument("--workers",  type=int, default=int(os.environ.get("WORKERS", 4)),
                        help="Parallel Ollama worker threads (default 4)")
    parser.add_argument("--db-url",   default=os.environ.get("DATABASE_URL", ""),
                        metavar="URL",
                        help="PostgreSQL URL — e.g. postgresql://user:pass@host:5432/portal. "
                             "Omit to use SQLite (portal.db).")
    args = parser.parse_args()

    OLLAMA_URL   = args.ollama.rstrip("/")
    PORT         = args.port
    MAX_WORKERS  = args.workers
    DATABASE_URL = args.db_url.strip()

    # Select backend
    if DATABASE_URL:
        try:
            import psycopg2  # noqa: F401
        except ImportError:
            print("[ERROR] psycopg2-binary is required for PostgreSQL.")
            print("        pip install psycopg2-binary")
            sys.exit(1)
        DB_BACKEND = "postgres"
    else:
        DB_BACKEND = "sqlite"

    # ── Cache index.html ──────────────────────────────────────────────────────
    with open(INDEX_PATH, "rb") as f:
        INDEX_CACHE = f.read()
    if OLLAMA_URL:
        injection = f'<script>window.__OLLAMA_URL__="{OLLAMA_URL}";</script>'.encode()
        INDEX_CACHE = INDEX_CACHE.replace(b"</head>", injection + b"</head>", 1)

    # ── Database ───────────────────────────────────────────────────────────────
    db_init()

    # ── Ollama worker pool ─────────────────────────────────────────────────────
    start_workers(MAX_WORKERS)

    # ── Start server ───────────────────────────────────────────────────────────
    os.chdir(BASE_DIR)
    httpd   = ThreadingHTTPServer(("", PORT), Handler)
    app_url = f"http://localhost:{PORT}"
    db_info = DATABASE_URL.split("@")[-1] if DATABASE_URL else "portal.db (SQLite)"

    print(f"\n  ╔══════════════════════════════════════════╗")
    print(f"  ║   GMAT & GRE Practice Portal             ║")
    print(f"  ╠══════════════════════════════════════════╣")
    print(f"  ║  URL      {app_url:<31}║")
    print(f"  ║  Workers  {MAX_WORKERS:<31}║")
    if OLLAMA_URL:
        short = OLLAMA_URL[:31]
        print(f"  ║  Ollama   {short:<31}║")
    print(f"  ║  DB       {db_info[:31]:<31}║")
    print(f"  ╚══════════════════════════════════════════╝\n")

    try:
        import webbrowser
        webbrowser.open(app_url)
    except Exception:
        pass

    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n  Server stopped.")
        sys.exit(0)
