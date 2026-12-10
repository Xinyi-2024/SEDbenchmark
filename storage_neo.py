#!/usr/bin/env python3
"""
On-disk storage report for a Neo4j benchmark database.

Reads the store files directly (os.walk / os.stat), so it has to run on the
machine that holds the Neo4j data directory. No APOC or neo4j-admin needed.

    data   = everything under <db-path>/ except schema/index/
    index  = everything under <db-path>/schema/index/ (range, lookup and
             fulltext indexes)

Each size is reported twice: apparent (st_size) and allocated
(st_blocks * 512, the disk blocks actually used). Allocated is the number
used for the comparison with the other databases. On Windows st_blocks does
not exist and allocated falls back to apparent.

Transaction logs (data/transactions/<db>/) are reported separately and are
not part of the total, like the MongoDB journal and the PostgreSQL WAL.

Usage:
    python storage_neo.py --db-path /path/to/data/databases/neo4j --no-counts

    export NEO4J_PASSWORD='...'
    python storage_neo.py --db-path /path/to/data/databases/neo4j --uri bolt://localhost:7687

    python storage_neo.py --db-path ... --tx-log-path /custom/path
"""

from __future__ import annotations

import argparse
import csv
import os
from collections import defaultdict
from pathlib import Path


def human_size(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024.0 or unit == "TB":
            return f"{size:.2f} {unit}"
        size /= 1024.0
    return f"{size:.2f} TB"


# A file goes into the first bucket with a matching substring, so the more
# specific names (e.g. propertystore.db.strings) come first.
STORE_FILE_BUCKETS = [
    ("relationship_store",   ["relationshipstore.db", "relationshipgroupstore.db"]),
    ("node_store",           ["nodestore.db", "nodelabelstore.db", "label_index",
                              "token-index", "TOKEN_LABEL_INDEX"]),
    ("property_strings",     ["propertystore.db.strings"]),
    ("property_arrays",      ["propertystore.db.arrays"]),
    ("property_store",       ["propertystore.db"]),
    ("labels_and_reltypes",  ["labeltokenstore.db", "relationshiptypestore.db",
                              "propertykeytokenstore.db"]),
    ("schema_definitions",   ["schemastore.db"]),
    ("counts_and_degrees",   ["counts.db", "relationshipgroupdegreesstore.db",
                              ".id"]),
    ("neostore_header",      ["neostore"]),
]


def classify(rel_path: str) -> str:
    lower = rel_path.lower()
    for bucket, needles in STORE_FILE_BUCKETS:
        if any(needle.lower() in lower for needle in needles):
            return bucket
    return "other"


_warned_no_st_blocks = False


def _sizes_of(fpath: Path) -> tuple[int, int]:
    """(apparent, allocated) size of one file."""
    global _warned_no_st_blocks
    st = fpath.stat()
    apparent = st.st_size
    st_blocks = getattr(st, "st_blocks", None)
    if st_blocks is None:
        if not _warned_no_st_blocks:
            print("  warning: st_blocks not available on this platform, "
                  "allocated size is set to the apparent size")
            _warned_no_st_blocks = True
        return apparent, apparent
    return apparent, st_blocks * 512


def new_size_acc() -> dict:
    return {"apparent": 0, "allocated": 0}


def walk_sizes(root: Path, skip_dirname: str | None = None):
    """Yield (relative_path, apparent, allocated) for every file under root,
    skipping the top-level subdirectory skip_dirname."""
    if not root.is_dir():
        return
    for dirpath, dirnames, filenames in os.walk(root):
        rel_dir = Path(dirpath).relative_to(root)
        if skip_dirname is not None and rel_dir.parts[:1] == (skip_dirname,):
            dirnames[:] = []
            continue
        for fname in filenames:
            fpath = Path(dirpath) / fname
            try:
                apparent, allocated = _sizes_of(fpath)
            except OSError:
                continue
            yield str(rel_dir / fname), apparent, allocated


def sum_sizes(root: Path, skip_dirname: str | None = None) -> dict:
    acc = new_size_acc()
    for _, apparent, allocated in walk_sizes(root, skip_dirname=skip_dirname):
        acc["apparent"] += apparent
        acc["allocated"] += allocated
    return acc


def report_store_sizes(db_path: Path) -> dict:
    # schema/ is skipped in the data walk; schema/index/ is counted as index,
    # the rest of schema/ is added back to the data below
    index_dir_name = "schema"
    data_files: dict[str, dict] = defaultdict(new_size_acc)
    other_files: list[tuple[str, int, int]] = []

    for rel_path, apparent, allocated in walk_sizes(db_path, skip_dirname=index_dir_name):
        bucket = classify(rel_path)
        data_files[bucket]["apparent"] += apparent
        data_files[bucket]["allocated"] += allocated
        if bucket == "other":
            other_files.append((rel_path, apparent, allocated))

    index_root = db_path / "schema" / "index"
    index_sizes = sum_sizes(index_root)

    schema_root = db_path / "schema"
    if schema_root.is_dir():
        for dirpath, dirnames, filenames in os.walk(schema_root):
            rel_dir = Path(dirpath).relative_to(schema_root)
            if rel_dir.parts[:1] == ("index",):
                dirnames[:] = []
                continue
            for fname in filenames:
                fpath = Path(dirpath) / fname
                try:
                    apparent, allocated = _sizes_of(fpath)
                except OSError:
                    continue
                data_files["schema_definitions"]["apparent"] += apparent
                data_files["schema_definitions"]["allocated"] += allocated

    data_apparent = sum(v["apparent"] for v in data_files.values())
    data_allocated = sum(v["allocated"] for v in data_files.values())

    return {
        "data_apparent": data_apparent,
        "data_allocated": data_allocated,
        "index_apparent": index_sizes["apparent"],
        "index_allocated": index_sizes["allocated"],
        "total_apparent": data_apparent + index_sizes["apparent"],
        "total_allocated": data_allocated + index_sizes["allocated"],
        "data_breakdown": {k: dict(v) for k, v in data_files.items()},
        "unclassified_files": other_files,
    }


def derive_tx_log_path(db_path: Path) -> Path | None:
    """data/databases/<db> -> data/transactions/<db>, if that directory exists."""
    parts = db_path.parts
    if "databases" in parts:
        idx = len(parts) - 1 - parts[::-1].index("databases")
        candidate = Path(*parts[:idx], "transactions", *parts[idx + 1:])
        if candidate.is_dir():
            return candidate
    return None


def fetch_counts(uri: str, user: str, password: str) -> dict:
    """Node and relationship counts per label / type (context only)."""
    from neo4j import GraphDatabase  # only needed without --no-counts

    driver = GraphDatabase.driver(uri, auth=(user, password))
    result = {"labels": {}, "rel_types": {}, "total_nodes": 0, "total_rels": 0}
    try:
        with driver.session() as s:
            labels = [r["label"] for r in s.run("CALL db.labels() YIELD label RETURN label").data()]
            for label in labels:
                safe = label.replace("`", "``")
                cnt = s.run(f"MATCH (n:`{safe}`) RETURN count(n) AS c").single()["c"]
                result["labels"][label] = cnt

            rel_types = [r["relationshipType"] for r in
                         s.run("CALL db.relationshipTypes() YIELD relationshipType "
                               "RETURN relationshipType").data()]
            for rtype in rel_types:
                safe = rtype.replace("`", "``")
                cnt = s.run(f"MATCH ()-[r:`{safe}`]->() RETURN count(r) AS c").single()["c"]
                result["rel_types"][rtype] = cnt

            result["total_nodes"] = s.run("MATCH (n) RETURN count(n) AS c").single()["c"]
            result["total_rels"] = s.run("MATCH ()-->() RETURN count(*) AS c").single()["c"]
    finally:
        driver.close()
    return result


def _fmt_pair(apparent: int, allocated: int) -> str:
    return (f"allocated={human_size(allocated):>10} ({allocated} B)   "
            f"apparent={human_size(apparent):>10} ({apparent} B)")


def print_report(db_path: Path, sizes: dict, tx_log_sizes: dict | None, counts: dict | None):
    print(f"Neo4j storage report: {db_path}\n")

    print("Summary")
    print(f"  data  : {_fmt_pair(sizes['data_apparent'], sizes['data_allocated'])}")
    print(f"  index : {_fmt_pair(sizes['index_apparent'], sizes['index_allocated'])}")
    print(f"  total : {_fmt_pair(sizes['total_apparent'], sizes['total_allocated'])}")
    print()

    print("Data store by file type")
    for bucket, v in sorted(sizes["data_breakdown"].items(), key=lambda kv: -kv[1]["allocated"]):
        print(f"    {bucket:<22} {_fmt_pair(v['apparent'], v['allocated'])}")
    if sizes["unclassified_files"]:
        print("\n  unclassified files:")
        for rel_path, apparent, allocated in sorted(sizes["unclassified_files"], key=lambda t: -t[2]):
            print(f"      {rel_path:<50} {_fmt_pair(apparent, allocated)}")
    print()

    if tx_log_sizes is not None:
        print("Transaction logs (not in total)")
        print(f"  {_fmt_pair(tx_log_sizes['apparent'], tx_log_sizes['allocated'])}")
        print()

    if counts is not None:
        print(f"Nodes: {counts['total_nodes']}")
        for label, c in sorted(counts["labels"].items(), key=lambda kv: -kv[1]):
            print(f"    :{label:<20} {c}")
        print(f"Relationships: {counts['total_rels']}")
        for rtype, c in sorted(counts["rel_types"].items(), key=lambda kv: -kv[1]):
            print(f"    :{rtype:<20} {c}")
        print()


def write_csv(path: Path, db_path: Path, sizes: dict, tx_log_sizes: dict | None, counts: dict | None):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["metric", "category", "apparent_bytes", "allocated_bytes",
                         "human_apparent", "human_allocated"])

        def row(metric, category, apparent, allocated):
            writer.writerow([metric, category, apparent, allocated,
                             human_size(apparent), human_size(allocated)])

        row("data_store_size", "summary", sizes["data_apparent"], sizes["data_allocated"])
        row("index_store_size", "summary", sizes["index_apparent"], sizes["index_allocated"])
        row("total_store_size", "summary", sizes["total_apparent"], sizes["total_allocated"])
        for bucket, v in sorted(sizes["data_breakdown"].items(), key=lambda kv: -kv[1]["allocated"]):
            row("data_store_breakdown", bucket, v["apparent"], v["allocated"])
        for rel_path, apparent, allocated in sizes["unclassified_files"]:
            row("data_store_unclassified_file", rel_path, apparent, allocated)
        if tx_log_sizes is not None:
            row("transaction_log_size_excluded", "summary",
                tx_log_sizes["apparent"], tx_log_sizes["allocated"])
        if counts is not None:
            writer.writerow(["node_count_total", "summary", counts["total_nodes"], "", "", ""])
            for label, c in counts["labels"].items():
                writer.writerow(["node_count_by_label", label, c, "", "", ""])
            writer.writerow(["relationship_count_total", "summary", counts["total_rels"], "", "", ""])
            for rtype, c in counts["rel_types"].items():
                writer.writerow(["relationship_count_by_type", rtype, c, "", "", ""])


def main():
    parser = argparse.ArgumentParser(description="Neo4j on-disk storage report")
    parser.add_argument("--db-path", required=True,
                        help="store directory, e.g. /var/lib/neo4j/data/databases/neo4j")
    parser.add_argument("--tx-log-path", default=None,
                        help="transaction log directory (default: data/transactions/<db>)")
    parser.add_argument("--no-counts", action="store_true",
                        help="do not connect over Bolt, report file sizes only")
    parser.add_argument("--uri", default="bolt://localhost:7687")
    parser.add_argument("--user", default="neo4j")
    parser.add_argument("--password", default=os.environ.get("NEO4J_PASSWORD"))
    parser.add_argument("--out", default="results/neo4j_storage_report.csv",
                        help="CSV output path")
    args = parser.parse_args()

    db_path = Path(args.db_path)
    if not db_path.is_dir():
        raise SystemExit(f"--db-path is not a directory: {db_path}")

    sizes = report_store_sizes(db_path)

    if args.tx_log_path:
        tx_path = Path(args.tx_log_path)
    else:
        tx_path = derive_tx_log_path(db_path)
    tx_log_sizes = None
    if tx_path is not None and tx_path.is_dir():
        tx_log_sizes = sum_sizes(tx_path)

    counts = None
    if not args.no_counts:
        if not args.password:
            raise SystemExit("No password given. Use --password, set NEO4J_PASSWORD, "
                             "or run with --no-counts.")
        counts = fetch_counts(args.uri, args.user, args.password)

    print_report(db_path, sizes, tx_log_sizes, counts)
    out_path = Path(args.out)
    write_csv(out_path, db_path, sizes, tx_log_sizes, counts)
    print(f"Wrote CSV to {out_path}")


if __name__ == "__main__":
    main()