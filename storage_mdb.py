#!/usr/bin/env python3
"""
On-disk storage report for a MongoDB benchmark database.

Everything is read over the normal connection (dbStats and $collStats), so no
access to the server's file system is needed.

    data   = dbStats.storageSize   collections on disk, WiredTiger-compressed
    index  = dbStats.indexSize     all indexes on disk, including _id and text
    total  = data + index          (dbStats.totalSize where available)

dataSize (the uncompressed BSON size) is reported for context only; the
difference to storageSize is compression. The WiredTiger journal is not
included: it is shared by all databases of a mongod and is not reported per
database, just as the PostgreSQL WAL and the Neo4j transaction logs are left
out in storage_pg.py and storage_neo.py.

Usage:
    python storage_mdb.py --db benchmark_mongo_s --out results/mongodb_storage_report.csv
    python storage_mdb.py --db benchmark_mongo_s --no-counts
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import OperationFailure


def human_size(n) -> str:
    if n is None:
        return "n/a"
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} TB"


def _fmt(nbytes) -> str:
    if nbytes is None:
        return f"{'n/a':>10}"
    return f"{human_size(nbytes):>10} ({int(nbytes)} B)"


def report_db_sizes(db: Database) -> dict:
    st = db.command("dbStats", scale=1)
    storage = st.get("storageSize")
    index = st.get("indexSize")
    total = st.get("totalSize")
    if total is None and storage is not None and index is not None:
        total = storage + index
    return {
        "data_storage": storage,
        "index_storage": index,
        "total_storage": total,
        "data_logical": st.get("dataSize"),
        "index_count": st.get("indexes"),
        "objects": st.get("objects"),
        "collections": st.get("collections"),
        "views": st.get("views"),
        "fs_used": st.get("fsUsedSize"),
        "fs_total": st.get("fsTotalSize"),
    }


def report_collection_sizes(db: Database, want_counts: bool) -> tuple[list[dict], list[dict]]:
    """Per-collection sizes and a flat list of all indexes. Views and
    system.* collections are skipped."""
    per_collection: list[dict] = []
    per_index: list[dict] = []

    for name in sorted(db.list_collection_names()):
        if name.startswith("system."):
            continue
        # $collStats instead of the collStats command, which is deprecated since 6.2
        try:
            stats_docs = list(db[name].aggregate([
                {"$collStats": {"storageStats": {"scale": 1}}}
            ]))
        except OperationFailure:
            continue    # view, no storage
        if not stats_docs:
            continue
        cs = stats_docs[0].get("storageStats") or {}
        if not cs:
            continue

        index_sizes = cs.get("indexSizes", {}) or {}
        total_index = cs.get("totalIndexSize", sum(index_sizes.values()) if index_sizes else 0)
        row = {
            "collection": name,
            "storage_bytes": cs.get("storageSize", 0),
            "logical_bytes": cs.get("size", 0),
            "free_storage": cs.get("freeStorageSize"),
            "index_bytes": total_index,
            "nindexes": cs.get("nindexes", len(index_sizes)),
            "count": cs.get("count") if want_counts else None,
        }
        per_collection.append(row)

        for idx_name, idx_bytes in index_sizes.items():
            per_index.append({
                "collection": name,
                "index_name": idx_name,
                # type guessed from the default index name ("<field>_text" for text indexes)
                "index_type": ("id" if idx_name == "_id_"
                               else "text" if idx_name.endswith("_text") or "_text_" in idx_name
                               else "btree"),
                "bytes": idx_bytes,
            })

    per_collection.sort(key=lambda r: -(r["storage_bytes"] + r["index_bytes"]))
    per_index.sort(key=lambda r: -r["bytes"])
    return per_collection, per_index


def print_report(db_name: str, sizes: dict, per_collection: list[dict],
                 per_index: list[dict], want_counts: bool):
    print(f"MongoDB storage report: {db_name}\n")

    print("Summary (on disk, compressed)")
    print(f"  data                 : {_fmt(sizes['data_storage'])}")
    print(f"  index                : {_fmt(sizes['index_storage'])}")
    print(f"  total                : {_fmt(sizes['total_storage'])}")
    print(f"  data (uncompressed)  : {_fmt(sizes['data_logical'])}")
    if sizes["objects"] is not None:
        print(f"  documents: {sizes['objects']:,}   collections: {sizes['collections']}   "
              f"indexes: {sizes['index_count']}")
    print()

    print("Collections")
    for r in per_collection:
        free = ""
        if r["free_storage"]:
            free = f"  free={human_size(r['free_storage'])}"
        cnt = f"  count={r['count']:,}" if (want_counts and r["count"] is not None) else ""
        print(f"    {r['collection']:<32} "
              f"storage={_fmt(r['storage_bytes'])}  "
              f"index={_fmt(r['index_bytes'])} (n={r['nindexes']})  "
              f"logical={_fmt(r['logical_bytes'])}{free}{cnt}")
    print()

    print("Indexes")
    for idx in per_index:
        print(f"    {idx['collection']:<28} {idx['index_name']:<40} "
              f"[{idx['index_type']:<5}] {_fmt(idx['bytes'])}")
    print()

    if sizes["fs_used"] is not None and sizes["fs_total"] is not None:
        print(f"File system of dbPath (whole volume): used {human_size(sizes['fs_used'])} "
              f"of {human_size(sizes['fs_total'])}")
        print()


def write_csv(path: Path, db_name: str, sizes: dict, per_collection: list[dict],
              per_index: list[dict], want_counts: bool):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        # is_total_component: rows that add up to total_store_size (data and
        # index only, so summing the flagged rows does not count anything twice)
        writer.writerow(["metric", "category", "storage_bytes", "logical_bytes",
                         "human_storage", "human_logical", "is_total_component"])

        def row(metric, category, storage, logical, is_total):
            writer.writerow([metric, category,
                             "" if storage is None else int(storage),
                             "" if logical is None else int(logical),
                             human_size(storage) if storage is not None else "",
                             human_size(logical) if logical is not None else "",
                             is_total])

        row("data_store_size", "summary", sizes["data_storage"], sizes["data_logical"], True)
        row("index_store_size", "summary", sizes["index_storage"], None, True)
        row("total_store_size", "summary", sizes["total_storage"], None, False)
        for r in per_collection:
            row("data_store_breakdown", r["collection"], r["storage_bytes"], r["logical_bytes"], False)
        for idx in per_index:
            row("index_store_breakdown",
                f"{idx['collection']}.{idx['index_name']} ({idx['index_type']})",
                idx["bytes"], None, False)
        if want_counts:
            for r in per_collection:
                if r["count"] is not None:
                    writer.writerow(["document_count", r["collection"], r["count"],
                                     "", "", "", False])


def build_mongo_uri(args) -> str:
    if args.uri:
        return args.uri
    auth = f"{args.user}:{args.password}@" if args.user else ""
    uri = f"mongodb://{auth}{args.host}:{args.port}/"
    params = []
    if args.tls:
        params.append("tls=true")
    if args.tls_ca_file:
        params.append(f"tlsCAFile={args.tls_ca_file}")
    if args.tls_insecure:
        params.append("tlsAllowInvalidCertificates=true")
        params.append("tlsAllowInvalidHostnames=true")
    if args.user:
        params.append(f"authSource={args.auth_db}")
    if params:
        uri += "?" + "&".join(params)
    return uri


def _redact_uri(uri: str) -> str:
    if "@" not in uri:
        return uri
    scheme_and_creds, rest = uri.split("@", 1)
    if "://" not in scheme_and_creds or ":" not in scheme_and_creds.split("://", 1)[1]:
        return uri
    scheme, creds = scheme_and_creds.split("://", 1)
    user = creds.split(":", 1)[0]
    return f"{scheme}://{user}:***@{rest}"


def main():
    parser = argparse.ArgumentParser(description="MongoDB on-disk storage report")
    parser.add_argument("--uri", default=None,
                        help="full connection URI, overrides --host/--port/--tls/--user")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=27017)
    parser.add_argument("--user", default=None)
    parser.add_argument("--password", default=None)
    parser.add_argument("--auth-db", default="admin")
    parser.add_argument("--tls", dest="tls", action="store_true", default=False)
    parser.add_argument("--no-tls", dest="tls", action="store_false")
    parser.add_argument("--tls-ca-file", default=None)
    parser.add_argument("--tls-insecure", action="store_true")
    parser.add_argument("--db", default="benchmark_mongo_s")
    parser.add_argument("--no-counts", action="store_true",
                        help="leave out per-collection document counts")
    parser.add_argument("--out", default="results/mongodb_storage_report.csv",
                        help="CSV output path")
    args = parser.parse_args()

    uri = build_mongo_uri(args)
    client = MongoClient(uri)
    db = client[args.db]
    print(f"Connecting to {_redact_uri(uri)} / db={args.db}")

    want_counts = not args.no_counts
    sizes = report_db_sizes(db)
    per_collection, per_index = report_collection_sizes(db, want_counts)

    print_report(args.db, sizes, per_collection, per_index, want_counts)
    out_path = Path(args.out)
    write_csv(out_path, args.db, sizes, per_collection, per_index, want_counts)
    print(f"Wrote CSV to {out_path}")
    client.close()


if __name__ == "__main__":
    main()