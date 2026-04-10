#!/usr/bin/env python3
"""
SQLite → PostgreSQL Data Migration
====================================
Migrates all data from portal.db (SQLite) to a PostgreSQL database.

Usage:
    pip install psycopg2-binary
    python migrate_to_postgres.py --pg-url "postgresql://user:pass@host:5432/dbname"

Or set the DATABASE_URL environment variable:
    DATABASE_URL="postgresql://user:pass@host:5432/dbname" python migrate_to_postgres.py

The script is IDEMPOTENT — safe to run multiple times.
All inserts use ON CONFLICT DO NOTHING so existing rows are skipped.
"""

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    print("[ERROR] psycopg2-binary is not installed.")
    print("        Run:  pip install psycopg2-binary")
    sys.exit(1)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH  = os.path.join(BASE_DIR, "portal.db")


# ─────────────────────────────────────────────────────────────────────────────
# DDL — PostgreSQL schema (matches server.py SQLite schema exactly)
# ─────────────────────────────────────────────────────────────────────────────
POSTGRES_DDL = """
CREATE TABLE IF NOT EXISTS questions (
    id          SERIAL PRIMARY KEY,
    exam        TEXT    NOT NULL,
    section     TEXT    NOT NULL,
    type        TEXT    NOT NULL,
    difficulty  TEXT    NOT NULL,
    concept     TEXT,
    content     TEXT    NOT NULL,
    used_count  INTEGER NOT NULL DEFAULT 0,
    created_at  BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
);
CREATE INDEX IF NOT EXISTS idx_slot ON questions(exam, section, type, difficulty);

CREATE TABLE IF NOT EXISTS progress (
    student_id  TEXT    NOT NULL,
    exam        TEXT    NOT NULL,
    section     TEXT    NOT NULL,
    q_type      TEXT    NOT NULL,
    difficulty  TEXT    NOT NULL,
    concept     TEXT,
    correct     INTEGER NOT NULL,
    time_taken  INTEGER,
    answered_at BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT,
    PRIMARY KEY (student_id, answered_at, q_type)
);

CREATE TABLE IF NOT EXISTS sessions (
    session_id  TEXT    PRIMARY KEY,
    student_id  TEXT    NOT NULL,
    exam        TEXT    NOT NULL,
    section     TEXT    NOT NULL,
    started_at  BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT,
    ended_at    BIGINT,
    score_est   INTEGER
);

CREATE TABLE IF NOT EXISTS mock_results (
    id              SERIAL PRIMARY KEY,
    student_id      TEXT    NOT NULL,
    exam            TEXT    NOT NULL,
    exam_label      TEXT,
    score           TEXT,
    accuracy        INTEGER,
    section_scores  TEXT,
    detail          TEXT,
    taken_at        BIGINT  NOT NULL DEFAULT EXTRACT(EPOCH FROM NOW())::BIGINT
);
CREATE INDEX IF NOT EXISTS idx_mock_student ON mock_results(student_id, taken_at DESC);
"""


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────
def sqlite_conn():
    if not os.path.exists(DB_PATH):
        print(f"[ERROR] SQLite database not found: {DB_PATH}")
        sys.exit(1)
    c = sqlite3.connect(DB_PATH)
    c.row_factory = sqlite3.Row
    return c


def pg_conn(pg_url):
    try:
        conn = psycopg2.connect(pg_url)
        return conn
    except Exception as e:
        print(f"[ERROR] Cannot connect to PostgreSQL: {e}")
        sys.exit(1)


def count_rows(sqlite_c, table):
    return sqlite_c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


# ─────────────────────────────────────────────────────────────────────────────
# Per-table migrations
# ─────────────────────────────────────────────────────────────────────────────
def migrate_questions(sqlite_c, pg_cur):
    rows = sqlite_c.execute(
        "SELECT id, exam, section, type, difficulty, concept, content, used_count, created_at "
        "FROM questions"
    ).fetchall()
    inserted = 0
    for r in rows:
        pg_cur.execute(
            """
            INSERT INTO questions (id, exam, section, type, difficulty, concept, content, used_count, created_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
            """,
            (r["id"], r["exam"], r["section"], r["type"], r["difficulty"],
             r["concept"], r["content"], r["used_count"], r["created_at"])
        )
        inserted += pg_cur.rowcount
    return len(rows), inserted


def migrate_progress(sqlite_c, pg_cur):
    rows = sqlite_c.execute(
        "SELECT student_id, exam, section, q_type, difficulty, concept, correct, time_taken, answered_at "
        "FROM progress"
    ).fetchall()
    inserted = 0
    for r in rows:
        pg_cur.execute(
            """
            INSERT INTO progress (student_id, exam, section, q_type, difficulty, concept, correct, time_taken, answered_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (student_id, answered_at, q_type) DO NOTHING
            """,
            (r["student_id"], r["exam"], r["section"], r["q_type"], r["difficulty"],
             r["concept"], r["correct"], r["time_taken"], r["answered_at"])
        )
        inserted += pg_cur.rowcount
    return len(rows), inserted


def migrate_sessions(sqlite_c, pg_cur):
    rows = sqlite_c.execute(
        "SELECT session_id, student_id, exam, section, started_at, ended_at, score_est "
        "FROM sessions"
    ).fetchall()
    inserted = 0
    for r in rows:
        pg_cur.execute(
            """
            INSERT INTO sessions (session_id, student_id, exam, section, started_at, ended_at, score_est)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (session_id) DO NOTHING
            """,
            (r["session_id"], r["student_id"], r["exam"], r["section"],
             r["started_at"], r["ended_at"], r["score_est"])
        )
        inserted += pg_cur.rowcount
    return len(rows), inserted


def migrate_mock_results(sqlite_c, pg_cur):
    rows = sqlite_c.execute(
        "SELECT id, student_id, exam, exam_label, score, accuracy, section_scores, detail, taken_at "
        "FROM mock_results"
    ).fetchall()
    inserted = 0
    for r in rows:
        pg_cur.execute(
            """
            INSERT INTO mock_results (id, student_id, exam, exam_label, score, accuracy, section_scores, detail, taken_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
            """,
            (r["id"], r["student_id"], r["exam"], r["exam_label"], r["score"],
             r["accuracy"], r["section_scores"], r["detail"], r["taken_at"])
        )
        inserted += pg_cur.rowcount
    return len(rows), inserted


def reset_sequences(pg_cur):
    """After bulk-inserting with explicit IDs, reset SERIAL sequences."""
    pg_cur.execute(
        "SELECT setval('questions_id_seq', COALESCE((SELECT MAX(id) FROM questions), 1), true)"
    )
    pg_cur.execute(
        "SELECT setval('mock_results_id_seq', COALESCE((SELECT MAX(id) FROM mock_results), 1), true)"
    )


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Migrate portal.db (SQLite) → PostgreSQL")
    parser.add_argument(
        "--pg-url",
        default=os.environ.get("DATABASE_URL", ""),
        metavar="URL",
        help="PostgreSQL connection URL (or set DATABASE_URL env var)"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Parse and count rows only — do not write to PostgreSQL"
    )
    args = parser.parse_args()

    if not args.pg_url:
        print("[ERROR] PostgreSQL URL required. Use --pg-url or set DATABASE_URL env var.")
        print("        Example: postgresql://postgres:password@localhost:5432/portal")
        sys.exit(1)

    print("\n  ╔══════════════════════════════════════════╗")
    print("  ║   SQLite → PostgreSQL Migration          ║")
    print("  ╚══════════════════════════════════════════╝\n")
    print(f"  SQLite source : {DB_PATH}")
    print(f"  PostgreSQL    : {args.pg_url.split('@')[-1]}")
    print(f"  Dry run       : {args.dry_run}\n")

    sqlite_c = sqlite_conn()

    # Count source rows
    for tbl in ("questions", "progress", "sessions", "mock_results"):
        try:
            n = count_rows(sqlite_c, tbl)
        except Exception:
            n = "N/A (table missing)"
        print(f"  [{tbl}]  {n} rows in SQLite")
    print()

    if args.dry_run:
        print("  Dry-run complete — no data written.\n")
        sqlite_c.close()
        return

    pg = pg_conn(args.pg_url)
    pg_cur = pg.cursor()

    # ── 1. Apply DDL ──────────────────────────────────────────────────────────
    print("  [1/3] Creating PostgreSQL schema...")
    pg_cur.execute(POSTGRES_DDL)
    pg.commit()
    print("        Schema ready.")

    # ── 2. Migrate data ───────────────────────────────────────────────────────
    print("  [2/3] Migrating data...")

    funcs = [
        ("questions",    migrate_questions),
        ("progress",     migrate_progress),
        ("sessions",     migrate_sessions),
        ("mock_results", migrate_mock_results),
    ]
    for name, fn in funcs:
        try:
            total, ins = fn(sqlite_c, pg_cur)
            pg.commit()
            print(f"        ✓ {name}: {total} rows read, {ins} inserted (skipped: {total - ins})")
        except Exception as e:
            pg.rollback()
            print(f"        ✗ {name}: FAILED — {e}")

    # ── 3. Reset sequences ────────────────────────────────────────────────────
    print("  [3/3] Resetting sequences...")
    reset_sequences(pg_cur)
    pg.commit()
    print("        ✓ Sequences updated.")

    pg_cur.close()
    pg.close()
    sqlite_c.close()

    print("\n  ✅ Migration complete!\n")
    print("  Next step: start server.py with --db-url to use PostgreSQL.\n")


if __name__ == "__main__":
    main()
