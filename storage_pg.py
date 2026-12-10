#!/usr/bin/env python3
"""
On-disk storage report for a PostgreSQL benchmark database.

Everything is measured with PostgreSQL's size functions over the normal
connection, so no access to the server's file system is needed. For every
ordinary table in the schema:

    data   = pg_table_size           heap + TOAST + free space / visibility maps
    index  = pg_indexes_size         all indexes (btree and GIN full-text)
    total  = pg_total_relation_size  data + index

These are page counts reported by PostgreSQL, a single number per relation
(there is no apparent/allocated split as in storage_neo.py).
pg_database_size() is printed as a check; the difference to the schema total
is mostly system catalogs.

WAL is reported separately and not included in the total. It belongs to the
whole cluster, not to this database. Reading it with pg_ls_waldir() needs
superuser or the pg_monitor role.

Usage:
    export PG_PASSWORD='...'
    python storage_pg.py --host localhost --port 5432 --db benchmark_pg_s \\
        --out results/pg_storage_report.csv
    python storage_pg.py --db benchmark_pg_s --exact-counts
"""

from __future__ import annotations

import argparse
import csv
import os
from pathlib import Path

import psycopg
from psycopg.rows import dict_row


def human_size(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} TB"


def _fmt(nbytes: int) -> str:
    return f"{human_size(nbytes):>10} ({nbytes} B)"


def report_table_sizes(conn, schema: str) -> dict:
    """Sizes of all ordinary tables (relkind 'r') in the schema."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT n.nspname AS schema,
                   c.relname AS table_name,
                   pg_table_size(c.oid)          AS table_bytes,
                   pg_indexes_size(c.oid)        AS index_bytes,
                   pg_total_relation_size(c.oid) AS total_bytes
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relkind = 'r'
            ORDER BY total_bytes DESC
        """, (schema,))
        tables = cur.fetchall()

    data_bytes = sum(t["table_bytes"] for t in tables)
    index_bytes = sum(t["index_bytes"] for t in tables)
    total_bytes = sum(t["total_bytes"] for t in tables)

    return {
        "data_bytes": data_bytes,
        "index_bytes": index_bytes,
        "total_bytes": total_bytes,
        "per_table": tables,
    }


def report_index_sizes(conn, schema: str) -> list[dict]:
    """Size and access method (btree, gin, ...) of every index in the schema."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT n.nspname   AS schema,
                   t.relname   AS table_name,
                   i.relname   AS index_name,
                   am.amname   AS index_type,
                   pg_relation_size(i.oid) AS bytes
            FROM pg_index x
            JOIN pg_class i       ON i.oid = x.indexrelid
            JOIN pg_class t       ON t.oid = x.indrelid
            JOIN pg_namespace n   ON n.oid = t.relnamespace
            JOIN pg_am am         ON am.oid = i.relam
            WHERE n.nspname = %s
            ORDER BY bytes DESC
        """, (schema,))
        return cur.fetchall()


def report_database_size(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_database_size(current_database())")
        return cur.fetchone()[0]


def report_wal_size(conn) -> dict | None:
    """WAL size, or an error message if the role is not allowed to read it."""
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(SUM(size), 0), COUNT(*) FROM pg_ls_waldir()")
            wal_bytes, segment_count = cur.fetchone()
            return {"bytes": wal_bytes, "segment_count": segment_count, "error": None}
    except psycopg.errors.InsufficientPrivilege as exc:
        conn.rollback()
        return {"bytes": None, "segment_count": None, "error": str(exc)}


def report_row_counts(conn, schema: str, exact: bool) -> list[dict]:
    """Row counts per table: n_live_tup estimates by default, or exact
    COUNT(*) (full scans) with exact=True."""
    if not exact:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("""
                SELECT relname AS table_name, n_live_tup AS row_count
                FROM pg_stat_user_tables
                WHERE schemaname = %s
                ORDER BY n_live_tup DESC
            """, (schema,))
            rows = cur.fetchall()
            for r in rows:
                r["exact"] = False
            return rows

    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            SELECT c.relname AS table_name
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relkind = 'r'
            ORDER BY c.relname
        """, (schema,))
        table_names = [r["table_name"] for r in cur.fetchall()]

    rows = []
    with conn.cursor() as cur:
        for name in table_names:
            cur.execute(f'SELECT COUNT(*) FROM "{schema}"."{name}"')
            rows.append({"table_name": name, "row_count": cur.fetchone()[0], "exact": True})
    rows.sort(key=lambda r: -r["row_count"])
    return rows


def print_report(schema: str, sizes: dict, indexes: list[dict], db_size: int,
                 wal: dict | None, row_counts: list[dict] | None):
    print(f"PostgreSQL storage report: schema {schema}\n")

    print("Summary")
    print(f"  data (tables + TOAST) : {_fmt(sizes['data_bytes'])}")
    print(f"  index                 : {_fmt(sizes['index_bytes'])}")
    print(f"  total                 : {_fmt(sizes['total_bytes'])}")
    gap = db_size - sizes["total_bytes"]
    print(f"  pg_database_size      : {_fmt(db_size)}  (difference {_fmt(gap)})")
    print()

    print("Tables")
    for t in sizes["per_table"]:
        print(f"    {t['table_name']:<32} "
              f"table={_fmt(t['table_bytes'])}  "
              f"index={_fmt(t['index_bytes'])}  "
              f"total={_fmt(t['total_bytes'])}")
    print()

    print("Indexes")
    for idx in indexes:
        print(f"    {idx['table_name']:<28} {idx['index_name']:<40} "
              f"[{idx['index_type']:<6}] {_fmt(idx['bytes'])}")
    print()

    print("WAL (whole cluster, not in total)")
    if wal is None or wal["error"]:
        err = wal["error"] if wal else "not measured"
        print(f"  not available: {err}")
    else:
        print(f"  {_fmt(wal['bytes'])} in {wal['segment_count']} segment files")
    print()

    if row_counts is not None:
        label = "exact" if row_counts and row_counts[0]["exact"] else "estimated"
        print(f"Row counts ({label})")
        for r in row_counts:
            print(f"    {r['table_name']:<32} {r['row_count']}")
        print()


def write_csv(path: Path, schema: str, sizes: dict, indexes: list[dict], db_size: int,
              wal: dict | None, row_counts: list[dict] | None):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        # is_total_component: rows that add up to total_store_size (data and
        # index only), same convention as storage_mdb.py
        writer.writerow(["metric", "category", "bytes_on_disk", "human_bytes",
                         "is_total_component"])

        def row(metric, category, nbytes, is_total_component):
            writer.writerow([metric, category, nbytes, human_size(nbytes),
                             is_total_component])

        row("data_store_size", "summary", sizes["data_bytes"], True)
        row("index_store_size", "summary", sizes["index_bytes"], True)
        row("total_store_size", "summary", sizes["total_bytes"], False)
        row("database_size_sanity_check", "summary", db_size, False)
        for t in sizes["per_table"]:
            row("data_store_breakdown", t["table_name"], t["table_bytes"], False)
        for idx in indexes:
            row("index_store_breakdown",
                f"{idx['table_name']}.{idx['index_name']} ({idx['index_type']})",
                idx["bytes"], False)
        if wal is not None and not wal["error"]:
            row("wal_size_excluded_from_total", "summary", wal["bytes"], False)
        if row_counts is not None:
            metric = "row_count_exact" if row_counts and row_counts[0]["exact"] else "row_count_estimate"
            for r in row_counts:
                writer.writerow([metric, r["table_name"], r["row_count"], "", False])


def main():
    parser = argparse.ArgumentParser(description="PostgreSQL on-disk storage report")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=5432)
    parser.add_argument("--user", default="postgres")
    parser.add_argument("--password", default=os.environ.get("PG_PASSWORD"))
    parser.add_argument("--db", default="benchmark_pg_s")
    parser.add_argument("--schema", default="public")
    parser.add_argument("--no-counts", action="store_true",
                        help="leave out row counts")
    parser.add_argument("--exact-counts", action="store_true",
                        help="exact COUNT(*) per table instead of n_live_tup estimates (slower)")
    parser.add_argument("--out", default="results/pg_storage_report.csv",
                        help="CSV output path")
    args = parser.parse_args()

    if not args.password:
        raise SystemExit("No password given. Use --password or set PG_PASSWORD.")

    dsn = (f"host={args.host} port={args.port} dbname={args.db} "
           f"user={args.user} password={args.password}")
    print(f"Connecting to {args.host}:{args.port}/{args.db} (schema={args.schema})")

    with psycopg.connect(dsn) as conn:
        conn.autocommit = True

        sizes = report_table_sizes(conn, args.schema)
        indexes = report_index_sizes(conn, args.schema)
        db_size = report_database_size(conn)
        wal = report_wal_size(conn)

        row_counts = None
        if not args.no_counts:
            row_counts = report_row_counts(conn, args.schema, exact=args.exact_counts)

    print_report(args.schema, sizes, indexes, db_size, wal, row_counts)
    out_path = Path(args.out)
    write_csv(out_path, args.schema, sizes, indexes, db_size, wal, row_counts)
    print(f"Wrote CSV to {out_path}")


if __name__ == "__main__":
    main()