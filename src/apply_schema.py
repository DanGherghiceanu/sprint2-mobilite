"""
apply_schema.py — run sql/schema.sql against the gold store (Neon), without needing psql.

  python -m src.apply_schema

Safe to re-run: every statement is CREATE ... IF NOT EXISTS / ADD COLUMN IF NOT EXISTS.
The pipeline also calls ensure_schema() before every gold load, so a missing schema is re-created
instead of failing half-way (e.g. after `python -m src.reset`, or on a brand-new Neon branch).
"""
from __future__ import annotations

from sqlalchemy import text

from . import config, storage
from .storage import gold_engine


def _statements() -> list[str]:
    sql = (config.ROOT / "sql" / "schema.sql").read_text(encoding="utf-8")
    # drop full-line comments, then split on ';' (the file has no functions or quoted semicolons)
    body = "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


def ensure_schema() -> int:
    """Create the gold/ops schemas and tables if missing. No-op on SQLite. Returns the number of statements run."""
    eng = gold_engine()
    if storage.IS_SQLITE:
        return 0
    stmts = _statements()
    with eng.begin() as c:
        for s in stmts:
            c.execute(text(s))
    return len(stmts)


def main() -> int:
    gold_engine()
    if storage.IS_SQLITE:
        print("DATABASE_URL is not set (or Neon is unreachable): nothing to apply on SQLite.")
        return 1
    n = ensure_schema()
    with gold_engine().connect() as c:
        rows = c.execute(text("SELECT table_schema, table_name FROM information_schema.tables "
                              "WHERE table_schema IN ('gold','ops') ORDER BY 1, 2")).fetchall()
    print(f"applied {n} statements; tables now present:")
    for sch, tbl in rows:
        print(f"  {sch}.{tbl}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
