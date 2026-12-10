#!/usr/bin/env python3
"""
MongoDB query-latency benchmark for the software evolution workloads.

Runs against the schema written by load_mdb.py. 26 workloads:
    W1, W2, W3, W5, W7, W8, W9, W11, W13, W17, W18, W19, W20, W21, W24, W25,
    W26, W27, W28, W29, W31, W33, W34, W36, W37, W39

Notes on equivalence with query_pg.py and query_neo.py:
  - Workloads about people use the available id fields (commits.author_id,
    issue_comments.author_id, reviews[].creator_id, ...) as grouping keys.
  - Null author ids are excluded wherever the PG version filters
    IS NOT NULL or uses COUNT(DISTINCT ...).
  - Results are returned with the same row granularity as PG/Neo4j (e.g. one
    row per ancestor in W18, one row per contributor in W31/W34).
  - W7 and W33 finish in Python (pair combinations, PageRank); that step is
    included in the measured time.
  - W20 uses the $text index, which matches whole words with its own
    stemming, so result counts can differ slightly from PG/Neo4j.

Each workload is timed at the client with time.perf_counter(), including the
round trip and reading the full result, as in the other two scripts.

Usage:
    python query_mdb.py --db benchmark_mongo_s --warmup 2 --runs 10 --out results/
    python query_mdb.py --workloads w01,w07,w18
    python query_mdb.py --params-file params.json    # see main()
"""

from __future__ import annotations

import argparse
import csv
import itertools
import json
import statistics
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from bson import ObjectId
from pymongo import MongoClient
from pymongo.database import Database

# Manual overrides applied after bootstrap_config(), e.g.
# {"sample_revision_hash": "abc123...", "tf_extension": "tf"}
CONFIG_OVERRIDES: dict = {}


# Parameter file: the first run writes the bootstrapped parameters (project,
# event date, W18 start commit, ...) to JSON, and all three benchmark scripts
# then read the same file so they query the same workload instance. Ids are
# stored as ObjectId hex (same as the PG ids); project names are stored for
# Neo4j, which keys projects by name.
_FROZEN_OID_KEYS = ["project_id", "competitor_project_ids", "project_ids", "project_pair"]
_FROZEN_DATE_KEYS = ["project_event_date", "window_start", "window_end", "event_date"]
_FROZEN_PLAIN_KEYS = ["sample_revision_hash", "security_search_terms", "path_prefixes", "top_n"]


def _oid_to_hex(v):
    if isinstance(v, list):
        return [str(x) for x in v]
    return str(v) if v is not None else None


def _hex_to_oid(v):
    if isinstance(v, list):
        return [ObjectId(x) for x in v]
    return ObjectId(v) if v is not None else None


def dump_params(cfg: dict, path: Path):
    names = cfg.get("_project_names", {})
    out: dict = {}
    for k in _FROZEN_OID_KEYS:
        out[k] = _oid_to_hex(cfg.get(k))
    for k in _FROZEN_DATE_KEYS:
        v = cfg.get(k)
        out[k] = v.isoformat() if hasattr(v, "isoformat") else v
    for k in _FROZEN_PLAIN_KEYS:
        out[k] = cfg.get(k)
    out["project_name"] = names.get(cfg.get("project_id"))
    out["competitor_project_names"] = [names.get(pid) for pid in cfg.get("competitor_project_ids", [])]
    out["project_names"] = [names.get(pid) for pid in cfg.get("project_ids", [])]
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, ensure_ascii=False, default=str)


def load_params(path: Path) -> dict:
    with open(path, encoding="utf-8") as f:
        raw = json.load(f)
    overrides: dict = {}
    for k in _FROZEN_OID_KEYS:
        if k in raw:
            overrides[k] = _hex_to_oid(raw[k])
    for k in _FROZEN_DATE_KEYS:
        if k in raw and raw[k] is not None:
            overrides[k] = datetime.fromisoformat(raw[k]) if isinstance(raw[k], str) else raw[k]
    for k in _FROZEN_PLAIN_KEYS:
        if k in raw:
            overrides[k] = raw[k]
    return overrides


def _median_commit_date(db: Database, project_id):
    # Median author_date of the project (sort + skip, works on all server
    # versions). Same value as PG's percentile_disc(0.5), which ignores NULLs.
    flt = {"project_id": project_id, "author_date": {"$ne": None}}
    count = db.commits.count_documents(flt)
    if count == 0:
        return None
    skip = (count - 1) // 2
    cursor = (db.commits.find(flt, {"author_date": 1})
              .sort("author_date", 1).skip(skip).limit(1))
    doc = next(iter(cursor), None)
    return doc["author_date"] if doc else None


def bootstrap_config(db: Database) -> dict:
    """Pick sample parameters from the loaded data."""
    cfg: dict = {}

    # All projects sorted by name (then _id), so the [:2]/[:5] slices are the
    # same projects as in the PG/Neo4j scripts.
    sample_projects = list(db.projects.find({}, {"_id": 1, "name": 1}).sort([("name", 1), ("_id", 1)]))
    cfg["all_sample_project_ids"] = [p["_id"] for p in sample_projects]
    cfg["_project_names"] = {p["_id"]: p.get("name") for p in sample_projects}
    cfg["project_ids"] = cfg["all_sample_project_ids"][:5]
    cfg["competitor_project_ids"] = cfg["all_sample_project_ids"][:2]
    cfg["project_pair"] = cfg["all_sample_project_ids"][:2]

    # Single-project workloads use the project with the most commits; ties are
    # broken by name, as in PG/Neo4j.
    per_project = list(db.commits.aggregate([
        {"$group": {"_id": "$project_id", "commit_count": {"$sum": 1}}},
    ]))
    names = cfg["_project_names"]
    per_project.sort(key=lambda d: (-d["commit_count"], names.get(d["_id"]) or ""))
    cfg["project_id"] = (per_project[0]["_id"] if per_project else
                         (cfg["all_sample_project_ids"][0]
                          if cfg["all_sample_project_ids"] else None))

    # global date range, used by the multi-project workload W1
    date_bounds = list(db.commits.aggregate([
        {"$match": {"author_date": {"$ne": None}}},
        {"$group": {"_id": None, "min_date": {"$min": "$author_date"}, "max_date": {"$max": "$author_date"}}}
    ]))
    if date_bounds:
        cfg["min_date"] = date_bounds[0]["min_date"]
        cfg["max_date"] = date_bounds[0]["max_date"]
    else:
        cfg["min_date"] = datetime(2015, 1, 1, tzinfo=timezone.utc)
        cfg["max_date"] = datetime(2025, 1, 1, tzinfo=timezone.utc)

    span = (cfg["max_date"] - cfg["min_date"]) if cfg["max_date"] and cfg["min_date"] else timedelta(days=365)
    cfg["window_start"] = cfg["min_date"]
    cfg["window_end"] = cfg["max_date"]
    cfg["event_date"] = cfg["min_date"] + span / 2 if cfg["min_date"] else datetime(2022, 1, 1, tzinfo=timezone.utc)
    cfg["event_window_delta"] = timedelta(days=90)

    # Date range and event date of the selected project (W5, W39). The event
    # date is the median commit date, so the window around it is never empty.
    if cfg["project_id"] is not None:
        p_bounds = list(db.commits.aggregate([
            {"$match": {"project_id": cfg["project_id"], "author_date": {"$ne": None}}},
            {"$group": {"_id": None, "min_date": {"$min": "$author_date"}, "max_date": {"$max": "$author_date"}}},
        ]))
    else:
        p_bounds = []
    cfg["project_min_date"] = p_bounds[0]["min_date"] if p_bounds else cfg["min_date"]
    cfg["project_max_date"] = p_bounds[0]["max_date"] if p_bounds else cfg["max_date"]

    median_date = _median_commit_date(db, cfg["project_id"]) if cfg["project_id"] is not None else None
    if median_date is not None:
        cfg["project_event_date"] = median_date
    else:
        project_span = cfg["project_max_date"] - cfg["project_min_date"]
        cfg["project_event_date"] = cfg["project_min_date"] + project_span / 2

    # W18 start commit: one with at least one parent resolved inside the tier.
    # Only deterministic within this database; pin it with --params-file.
    edge = db.commit_edges.find_one(
        {"project_id": cfg["project_id"], "parent_commit_id": {"$ne": None}},
        {"child_hash": 1}, sort=[("child_hash", 1)],
    ) if cfg["project_id"] is not None else None
    cfg["sample_revision_hash"] = edge["child_hash"] if edge else None

    cfg["tf_extension"] = "tf"
    # separate anchored prefixes so each $or branch can use the files.path index
    cfg["path_prefixes"] = [r"^\.github/workflows/", r"^src/test/"]
    cfg["security_search_terms"] = ["security", "dependabot", "CVE"]
    cfg["min_contributors"] = 1
    cfg["top_n"] = 10

    cfg.update(CONFIG_OVERRIDES)
    return cfg


def time_call(fn, *args, **kwargs):
    t0 = time.perf_counter()
    result = fn(*args, **kwargs)
    t1 = time.perf_counter()
    return (t1 - t0) * 1000.0, result


def run_benchmark(workloads: list[dict], db: Database, cfg: dict, warmup: int, runs: int) -> list[dict]:
    rows = []
    for wl in workloads:
        wid, title, fn = wl["id"], wl["title"], wl["fn"]
        print(f"[{wid}] {title}")
        try:
            for _ in range(warmup):
                fn(db, cfg)
        except Exception as exc:
            print(f"    warmup failed: {exc!r}, skipping")
            rows.append({"workload_id": wid, "title": title, "run": -1,
                         "latency_ms": None, "n_results": None, "error": str(exc)})
            continue

        for run_idx in range(runs):
            try:
                latency_ms, result = time_call(fn, db, cfg)
                n_results = len(result) if hasattr(result, "__len__") else None
                rows.append({"workload_id": wid, "title": title, "run": run_idx,
                             "latency_ms": latency_ms, "n_results": n_results, "error": ""})
            except Exception as exc:
                rows.append({"workload_id": wid, "title": title, "run": run_idx,
                             "latency_ms": None, "n_results": None, "error": str(exc)})
        ok = [r["latency_ms"] for r in rows if r["workload_id"] == wid and r["latency_ms"] is not None]
        if ok:
            print(f"    mean={statistics.mean(ok):.2f}ms  median={statistics.median(ok):.2f}ms  "
                  f"min={min(ok):.2f}ms  max={max(ok):.2f}ms  n={len(ok)}")
        else:
            print("    no successful runs")
    return rows


def write_csv(rows: list[dict], path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["workload_id", "title", "run", "latency_ms", "n_results", "error"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_summary_csv(rows: list[dict], path: Path):
    by_wid: dict[str, list[float]] = defaultdict(list)
    titles: dict[str, str] = {}
    for r in rows:
        if r["latency_ms"] is not None:
            by_wid[r["workload_id"]].append(r["latency_ms"])
        titles[r["workload_id"]] = r["title"]

    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["workload_id", "title", "n", "mean_ms", "median_ms", "stdev_ms", "min_ms", "max_ms", "p95_ms"])
        for wid, lat in sorted(by_wid.items()):
            lat_sorted = sorted(lat)
            p95 = lat_sorted[int(0.95 * (len(lat_sorted) - 1))] if lat_sorted else None
            writer.writerow([
                wid, titles[wid], len(lat),
                f"{statistics.mean(lat):.3f}", f"{statistics.median(lat):.3f}",
                f"{statistics.stdev(lat):.3f}" if len(lat) > 1 else "0",  # sample stdev
                f"{min(lat):.3f}", f"{max(lat):.3f}", f"{p95:.3f}" if p95 is not None else "",
            ])


WORKLOADS: list[dict] = []


def register(wid: str, title: str):
    def deco(fn):
        WORKLOADS.append({"id": wid, "title": title, "fn": fn})
        return fn
    return deco


@register("w01", "Cross-project Comparative Analysis - Project Interaction")
def w01_cross_project_comparison(db: Database, cfg: dict):
    project_ids = cfg["competitor_project_ids"]
    pipeline = [
        {"$match": {"project_id": {"$in": project_ids},
                    "author_date": {"$gte": cfg["window_start"], "$lte": cfg["window_end"]}}},
        {"$project": {"_id": 0, "project_id": 1, "author_id": 1,
                      "year": {"$year": "$author_date"}, "month": {"$month": "$author_date"},
                      "metric": {"$literal": "commits"}}},
        {"$unionWith": {"coll": "issues", "pipeline": [
            {"$match": {"project_id": {"$in": project_ids},
                        "created_at": {"$gte": cfg["window_start"], "$lte": cfg["window_end"]}}},
            {"$project": {"_id": 0, "project_id": 1,
                          "year": {"$year": "$created_at"}, "month": {"$month": "$created_at"},
                          "metric": {"$literal": "issues"}}},
        ]}},
        {"$unionWith": {"coll": "pull_requests", "pipeline": [
            {"$match": {"project_id": {"$in": project_ids},
                        "created_at": {"$gte": cfg["window_start"], "$lte": cfg["window_end"]}}},
            {"$project": {"_id": 0, "project_id": 1,
                          "year": {"$year": "$created_at"}, "month": {"$month": "$created_at"},
                          "metric": {"$literal": "prs"}}},
        ]}},
        {"$group": {"_id": {"project_id": "$project_id", "year": "$year", "month": "$month", "metric": "$metric"},
                    "count": {"$sum": 1},
                    # contributors are counted from commit rows only
                    "contributors": {"$addToSet": {"$cond": [
                        {"$and": [{"$eq": ["$metric", "commits"]}, {"$ne": ["$author_id", None]}]},
                        "$author_id", "$$REMOVE"]}}}},
        {"$project": {"_id": 0, "project_id": "$_id.project_id", "year": "$_id.year", "month": "$_id.month",
                      "metric": "$_id.metric", "count": 1,
                      "contributor_count": {"$size": {"$ifNull": ["$contributors", []]}}}},
        {"$sort": {"project_id": 1, "year": 1, "month": 1, "metric": 1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w02", "Temporal Aggregation - File Evolution Over Time")
def w02_file_evolution_over_time(db: Database, cfg: dict):
    pipeline = [
        {"$unwind": "$files"},
        {"$match": {"files.file_id": {"$ne": None}}},
        {"$group": {"_id": "$files.file_id",
                    "extension": {"$first": "$files.extension"},
                    "first_year": {"$min": {"$year": "$author_date"}}}},
        {"$group": {"_id": {"extension": "$extension", "year": "$first_year"},
                    "distinct_file_count": {"$sum": 1}}},
        {"$project": {"_id": 0, "extension": "$_id.extension", "year": "$_id.year",
                      "distinct_file_count": 1}},
        {"$sort": {"year": 1, "distinct_file_count": -1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w03", "Dependency Technical Lag - pom.xml modification intervals")
def w03_dependency_technical_lag(db: Database, cfg: dict):
    # one row per interval between consecutive changes of the same pom.xml
    pipeline = [
        {"$match": {"project_id": cfg["project_id"]}},
        {"$unwind": "$files"},
        {"$match": {"files.path": {"$regex": r"pom\.xml$"}}},
        {"$project": {"_id": 0, "path": "$files.path", "author_date": 1}},
        {"$sort": {"path": 1, "author_date": 1}},
        {"$group": {"_id": "$path", "dates": {"$push": "$author_date"}}},
        {"$project": {"_id": 0, "path": "$_id",
                      "interval_days": {
                          "$map": {
                              "input": {"$range": [1, {"$size": "$dates"}]},
                              "as": "i",
                              "in": {"$divide": [
                                  {"$subtract": [{"$arrayElemAt": ["$dates", "$$i"]},
                                                 {"$arrayElemAt": ["$dates", {"$subtract": ["$$i", 1]}]}]},
                                  86400000]},
                          }}}},
        {"$unwind": "$interval_days"},
        {"$project": {"_id": 0, "path": 1, "interval_days": 1}},
        {"$sort": {"path": 1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w05", "Time-Window Aggregation - Activity Around Events")
def w05_event_window_aggregation(db: Database, cfg: dict):
    event_date = cfg["project_event_date"]
    delta = cfg["event_window_delta"]
    pipeline = [
        {"$match": {"project_id": cfg["project_id"],
                    "author_date": {"$gte": event_date - delta, "$lt": event_date + delta}}},
        {"$addFields": {"period": {"$cond": [{"$lt": ["$author_date", event_date]}, "before", "after"]}}},
        {"$group": {"_id": "$period", "commit_count": {"$sum": 1},
                    "contributors": {"$addToSet": {"$cond": [
                        {"$ne": ["$author_id", None]}, "$author_id", "$$REMOVE"]}}}},
        {"$project": {"_id": 0, "period": "$_id", "commit_count": 1,
                      "contributor_count": {"$size": "$contributors"}}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w07", "Developer Collaboration Graph - Shared-File Co-edit Pairs")
def w07_developer_collaboration_graph(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"project_id": cfg["project_id"], "author_id": {"$ne": None}}},
        {"$unwind": "$files"},
        {"$group": {"_id": "$files.file_id", "authors": {"$addToSet": "$author_id"}}},
        {"$match": {"$expr": {"$gt": [{"$size": "$authors"}, 1]}}},
        {"$project": {"_id": 0, "authors": 1}},
    ]
    grouped = list(db.commits.aggregate(pipeline, allowDiskUse=True))
    pair_weights: Counter = Counter()
    for doc in grouped:
        for a, b in itertools.combinations(sorted(map(str, doc["authors"])), 2):
            pair_weights[(a, b)] += 1
    return [{"author_a": a, "author_b": b, "shared_files": w} for (a, b), w in pair_weights.items()]


# A commit hash that appears in more than one project is treated as a
# propagated patch.
@register("w08", "Temporal Propagation Analysis - Cross-Repo Patch Delay")
def w08_patch_propagation_delay(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"project_id": {"$in": cfg["all_sample_project_ids"]}}},
        {"$group": {"_id": {"hash": "$revision_hash", "project_id": "$project_id"},
                    "first_seen": {"$min": "$author_date"}}},
        {"$group": {"_id": "$_id.hash",
                    "occurrences": {"$push": {"project_id": "$_id.project_id", "first_seen": "$first_seen"}}}},
        {"$match": {"$expr": {"$gt": [{"$size": "$occurrences"}, 1]}}},
        {"$project": {"_id": 0, "revision_hash": "$_id",
                      "upstream_date": {"$min": "$occurrences.first_seen"},
                      "downstream_date": {"$max": "$occurrences.first_seen"}}},
        {"$addFields": {"propagation_delay_days": {
            "$divide": [{"$subtract": ["$downstream_date", "$upstream_date"]}, 86400000]}}},
        {"$sort": {"propagation_delay_days": -1}},
        {"$limit": 500},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w09", "Time-Windowed Aggregation - Project Activity Evolution")
def w09_project_activity_evolution(db: Database, cfg: dict):
    pipeline = [
        {"$project": {"_id": 0, "project_id": 1, "author_id": 1,
                      "year": {"$year": "$author_date"}, "month": {"$month": "$author_date"},
                      "type": {"$literal": "commit"}}},
        {"$unionWith": {"coll": "issues", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1,
                          "year": {"$year": "$created_at"}, "month": {"$month": "$created_at"},
                          "type": {"$literal": "issue"}}},
        ]}},
        {"$unionWith": {"coll": "pull_requests", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1,
                          "year": {"$year": "$created_at"}, "month": {"$month": "$created_at"},
                          "type": {"$literal": "pr"}}},
        ]}},
        {"$group": {
            "_id": {"project_id": "$project_id", "year": "$year", "month": "$month"},
            "commit_count": {"$sum": {"$cond": [{"$eq": ["$type", "commit"]}, 1, 0]}},
            "issue_count": {"$sum": {"$cond": [{"$eq": ["$type", "issue"]}, 1, 0]}},
            "pr_count": {"$sum": {"$cond": [{"$eq": ["$type", "pr"]}, 1, 0]}},
            "contributors": {"$addToSet": {"$cond": [
                {"$and": [{"$eq": ["$type", "commit"]}, {"$ne": ["$author_id", None]}]},
                "$author_id", "$$REMOVE"]}},
        }},
        {"$project": {"_id": 0, "project_id": "$_id.project_id", "year": "$_id.year", "month": "$_id.month",
                      "commit_count": 1, "issue_count": 1, "pr_count": 1,
                      "contributor_count": {"$size": "$contributors"}}},
        {"$sort": {"project_id": 1, "year": 1, "month": 1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w11", "Repository Maintenance Analytics - Per-Project Snapshot")
def w11_repository_maintenance_analytics(db: Database, cfg: dict):
    pipeline = [
        {"$project": {"project_id": 1, "author_id": 1, "file_count": {"$size": {"$ifNull": ["$files", []]}}}},
        {"$group": {"_id": "$project_id", "commit_count": {"$sum": 1},
                    "active_contributors": {"$addToSet": {"$cond": [
                        {"$ne": ["$author_id", None]}, "$author_id", "$$REMOVE"]}},
                    "total_files_changed": {"$sum": "$file_count"},
                    "avg_files_per_commit": {"$avg": "$file_count"}}},
        {"$project": {"_id": 0, "project_id": "$_id", "commit_count": 1,
                      "active_contributor_count": {"$size": "$active_contributors"},
                      "total_files_changed": 1, "avg_files_per_commit": 1}},
        {"$sort": {"commit_count": -1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w13", "File Editing Evolution - Hot-File Detection")
def w13_file_editing_evolution(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"project_id": cfg["project_id"]}},
        {"$unwind": "$files"},
        {"$group": {"_id": {"file_id": "$files.file_id",
                            "year": {"$year": "$author_date"}, "month": {"$month": "$author_date"}},
                    "edit_count": {"$sum": 1},
                    "lines_added": {"$sum": "$files.lines_added"},
                    "lines_deleted": {"$sum": "$files.lines_deleted"}}},
        {"$project": {"_id": 0, "file_id": "$_id.file_id", "year": "$_id.year", "month": "$_id.month",
                      "edit_count": 1, "lines_added": 1, "lines_deleted": 1}},
        {"$sort": {"edit_count": -1}},
        {"$limit": 100},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w17", "Pull Request State Filtering")
def w17_pr_state_filtering(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"state": "open"}},
        {"$match": {"reviews": {"$elemMatch": {"state": "CHANGES_REQUESTED"}}}},
        {"$project": {"_id": 0, "title": 1, "state": 1, "source_branch": 1, "target_branch": 1,
                      "created_at": 1,
                      "review_count": {"$size": {"$filter": {
                          "input": {"$ifNull": ["$reviews", []]}, "as": "r",
                          "cond": {"$eq": ["$$r.state", "CHANGES_REQUESTED"]}}}}}},
        {"$sort": {"created_at": -1}},
        {"$limit": 500},
    ]
    return list(db.pull_requests.aggregate(pipeline, allowDiskUse=True))


# Traverses commit_edges by commit id (parents were resolved per vcs_system
# by the loader). $graphLookup counts the first hop as depth 0, so 1 is added
# to match PG/Neo4j, where the direct parent has depth 1.
@register("w18", "Commit Ancestor Traversal")
def w18_commit_ancestor_traversal(db: Database, cfg: dict):
    if not cfg.get("sample_revision_hash"):
        return []
    pipeline = [
        {"$match": {"revision_hash": cfg["sample_revision_hash"], "project_id": cfg["project_id"]}},
        {"$graphLookup": {
            "from": "commit_edges",
            "startWith": "$_id",
            "connectFromField": "parent_commit_id",
            "connectToField": "child_commit_id",
            "as": "edges",
            "maxDepth": 49,
            "depthField": "depth",
            "restrictSearchWithMatch": {"project_id": cfg["project_id"]},
        }},
        {"$project": {"_id": 0, "edges": 1}},
        {"$unwind": "$edges"},
        {"$match": {"edges.parent_commit_id": {"$ne": None}}},
        {"$lookup": {"from": "commits", "localField": "edges.parent_commit_id",
                     "foreignField": "_id", "as": "anc"}},
        {"$unwind": "$anc"},
        {"$project": {"_id": 0, "revision_hash": "$anc.revision_hash",
                      "author_date": "$anc.author_date",
                      "depth": {"$add": ["$edges.depth", 1]}}},
        {"$sort": {"depth": 1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


# Only commit-issue links exist in the data; there is no commit-PR link.
@register("w19", "Cross-Entity Correlation - Commit <-> Issue")
def w19_cross_entity_correlation(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"project_id": cfg["project_id"], "linked_issue_ids": {"$exists": True, "$ne": []}}},
        {"$unwind": "$linked_issue_ids"},
        {"$lookup": {"from": "issues", "localField": "linked_issue_ids", "foreignField": "_id", "as": "issue"}},
        {"$unwind": "$issue"},
        {"$project": {"_id": 0, "commit_hash": "$revision_hash", "author_date": 1,
                      "issue_title": "$issue.title", "issue_status": "$issue.status",
                      "issue_created_at": "$issue.created_at"}},
        {"$limit": 2000},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w20", "PR Lifecycle Chain Analysis - Security Update PRs")
def w20_pr_lifecycle_chain_security(db: Database, cfg: dict):
    search_text = " ".join(cfg["security_search_terms"])    # $text ORs the words
    pipeline = [
        {"$match": {"$text": {"$search": search_text}}},
        {"$project": {
            "_id": 0, "title": 1, "state": 1, "created_at": 1,
            "first_review_at": {"$min": "$reviews.submitted_at"},
            "last_review_at": {"$max": "$reviews.submitted_at"},
            "review_count": {"$size": {"$ifNull": ["$reviews", []]}},
        }},
        {"$addFields": {"time_to_first_review_h": {
            "$cond": [{"$ne": ["$first_review_at", None]},
                      {"$divide": [{"$subtract": ["$first_review_at", "$created_at"]}, 3600000]}, None]}}},
        {"$sort": {"created_at": -1}},
        {"$limit": 500},
    ]
    return list(db.pull_requests.aggregate(pipeline, allowDiskUse=True))


@register("w21", "Pull Request First-Response Analysis")
def w21_pr_first_response(db: Database, cfg: dict):
    pipeline = [
        {"$project": {"_id": 0, "pull_request_id": 1, "created_at": 1, "responder_id": "$author_id"}},
        {"$unionWith": {"coll": "pull_request_review_comments", "pipeline": [
            {"$project": {"_id": 0, "pull_request_id": 1, "created_at": 1, "responder_id": "$creator_id"}},
        ]}},
        {"$sort": {"pull_request_id": 1, "created_at": 1}},
        {"$group": {"_id": "$pull_request_id", "first_response_at": {"$first": "$created_at"},
                    "first_responder_id": {"$first": "$responder_id"}}},
        {"$lookup": {"from": "pull_requests", "localField": "_id", "foreignField": "_id", "as": "pr"}},
        {"$unwind": "$pr"},
        {"$project": {"_id": 0, "pull_request_id": "$_id", "first_response_at": 1, "first_responder_id": 1,
                      "time_to_first_response_h": {
                          "$divide": [{"$subtract": ["$first_response_at", "$pr.created_at"]}, 3600000]}}},
        {"$limit": 2000},
    ]
    return list(db.pull_request_comments.aggregate(pipeline, allowDiskUse=True))


@register("w24", "Pull Request Lifecycle Analysis")
def w24_pr_lifecycle_analysis(db: Database, cfg: dict):
    pipeline = [
        {"$project": {
            "_id": 0, "created_at": 1, "state": 1,
            "first_review_at": {"$min": "$reviews.submitted_at"},
            "approved_at": {"$min": {"$map": {
                "input": {"$filter": {"input": {"$ifNull": ["$reviews", []]}, "as": "r",
                                      "cond": {"$eq": ["$$r.state", "APPROVED"]}}},
                "as": "a", "in": "$$a.submitted_at"}}},
        }},
        {"$addFields": {
            "time_to_first_review_h": {"$cond": [{"$ne": ["$first_review_at", None]},
                {"$divide": [{"$subtract": ["$first_review_at", "$created_at"]}, 3600000]}, None]},
            "time_to_approval_h": {"$cond": [{"$ne": ["$approved_at", None]},
                {"$divide": [{"$subtract": ["$approved_at", "$created_at"]}, 3600000]}, None]},
        }},
        {"$group": {"_id": None,
                    "avg_time_to_first_review_h": {"$avg": "$time_to_first_review_h"},
                    "avg_time_to_approval_h": {"$avg": "$time_to_approval_h"},
                    "pr_count": {"$sum": 1}}},
        {"$project": {"_id": 0, "avg_time_to_first_review_h": 1, "avg_time_to_approval_h": 1, "pr_count": 1}},
    ]
    return list(db.pull_requests.aggregate(pipeline, allowDiskUse=True))


@register("w25", "Repository Activity Status Transition")
def w25_repository_activity_status(db: Database, cfg: dict):
    pipeline = [
        {"$project": {"_id": 0, "project_id": 1, "date": "$author_date"}},
        {"$unionWith": {"coll": "issues", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "date": "$created_at"}}]}},
        {"$unionWith": {"coll": "pull_requests", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "date": "$created_at"}}]}},
        {"$unionWith": {"coll": "issue_comments", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "date": "$created_at"}}]}},
        {"$unionWith": {"coll": "pull_request_comments", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "date": "$created_at"}}]}},
        {"$addFields": {"year": {"$year": "$date"}, "month": {"$month": "$date"}}},
        {"$group": {"_id": {"project_id": "$project_id", "year": "$year", "month": "$month"},
                    "activity_count": {"$sum": 1}}},
        {"$addFields": {"status": {"$switch": {"branches": [
            {"case": {"$gte": ["$activity_count", 10]}, "then": "active"},
            {"case": {"$gte": ["$activity_count", 1]}, "then": "inactive"},
        ], "default": "dormant"}}}},
        {"$project": {"_id": 0, "project_id": "$_id.project_id", "year": "$_id.year", "month": "$_id.month",
                      "activity_count": 1, "status": 1}},
        {"$sort": {"project_id": 1, "year": 1, "month": 1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w26", "Cross-Entity Union Aggregation - Unified Activity Stream")
def w26_cross_entity_union_aggregation(db: Database, cfg: dict):
    pipeline = [
        {"$project": {"_id": 0, "project_id": 1, "date": "$author_date", "type": {"$literal": "commit"}}},
        {"$unionWith": {"coll": "issues", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "date": "$created_at", "type": {"$literal": "issue"}}}]}},
        {"$unionWith": {"coll": "pull_requests", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "date": "$created_at", "type": {"$literal": "pr"}}}]}},
        {"$unionWith": {"coll": "issue_comments", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "date": "$created_at", "type": {"$literal": "issue_comment"}}}]}},
        {"$unionWith": {"coll": "pull_request_comments", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "date": "$created_at", "type": {"$literal": "pr_comment"}}}]}},
        {"$addFields": {"year": {"$year": "$date"}, "month": {"$month": "$date"}}},
        {"$group": {"_id": {"project_id": "$project_id", "year": "$year", "month": "$month", "type": "$type"},
                    "count": {"$sum": 1}}},
        {"$project": {"_id": 0, "project_id": "$_id.project_id", "year": "$_id.year", "month": "$_id.month",
                      "type": "$_id.type", "count": 1}},
        {"$sort": {"project_id": 1, "year": 1, "month": 1, "type": 1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w27", "Large-Scale Commit-Author Join (author_id diversity proxy)")
def w27_commit_author_join_diversity(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"author_id": {"$ne": None}}},
        {"$group": {"_id": "$author_id", "commit_count": {"$sum": 1}}},
        {"$sort": {"commit_count": -1}},
    ]
    per_author = list(db.commits.aggregate(pipeline, allowDiskUse=True))
    total_commits = sum(a["commit_count"] for a in per_author)
    distinct_author_count = len(per_author)
    top_decile_n = max(1, round(distinct_author_count * 0.1))
    top_decile_commits = sum(a["commit_count"] for a in per_author[:top_decile_n])
    top_decile_share = (top_decile_commits / total_commits) if total_commits else None
    summary = {
        "distinct_author_count": distinct_author_count,
        "total_commits": total_commits,
        "top_decile_author_count": top_decile_n,
        "top_decile_commit_share": top_decile_share,
    }
    return [summary] + per_author[:50]


# Participants are comment authors plus event authors.
@register("w28", "Issue Full-Context Retrieval - Locked vs Non-locked")
def w28_issue_full_context(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"project_id": cfg["project_id"]}},
        {"$addFields": {"is_locked": {"$anyElementTrue": {"$map": {
            "input": {"$ifNull": ["$events", []]}, "as": "e",
            "in": {"$eq": ["$$e.status", "locked"]}}}}}},
        {"$lookup": {"from": "issue_comments", "localField": "_id", "foreignField": "issue_id", "as": "comments"}},
        {"$project": {
            "_id": 0, "title": 1, "status": 1, "is_locked": 1,
            "comment_count": {"$size": "$comments"},
            "event_count": {"$size": {"$ifNull": ["$events", []]}},
            "participants": {"$setUnion": [
                {"$filter": {
                    "input": {"$map": {"input": "$comments", "as": "c", "in": "$$c.author_id"}},
                    "as": "a", "cond": {"$ne": ["$$a", None]}}},
                {"$filter": {
                    "input": {"$map": {"input": {"$ifNull": ["$events", []]}, "as": "e", "in": "$$e.author_id"}},
                    "as": "a", "cond": {"$ne": ["$$a", None]}}},
            ]},
        }},
        {"$addFields": {"participant_count": {"$size": "$participants"}}},
        {"$group": {"_id": "$is_locked",
                    "avg_comment_count": {"$avg": "$comment_count"},
                    "avg_participant_count": {"$avg": "$participant_count"},
                    "issue_count": {"$sum": 1}}},
        {"$project": {"_id": 0, "is_locked": "$_id", "avg_comment_count": 1,
                      "avg_participant_count": 1, "issue_count": 1}},
    ]
    return list(db.issues.aggregate(pipeline, allowDiskUse=True))


@register("w29", "Repository File-Path Query")
def w29_repository_file_path_query(db: Database, cfg: dict):
    # sort before $push so sample_paths are the first 5 paths, as in PG
    pipeline = [
        {"$match": {"$or": [{"path": {"$regex": p}} for p in cfg["path_prefixes"]]}},
        {"$sort": {"project_id": 1, "path": 1}},
        {"$group": {"_id": "$project_id", "matching_file_count": {"$sum": 1},
                    "sample_paths": {"$push": "$path"}}},
        {"$project": {"_id": 0, "project_id": "$_id", "matching_file_count": 1,
                      "sample_paths": {"$slice": ["$sample_paths", 5]}}},
        {"$sort": {"matching_file_count": -1}},
    ]
    return list(db.files.aggregate(pipeline, allowDiskUse=True))


@register("w31", "Multi-Event Contributor Aggregation - Top-N per Project")
def w31_multi_event_contributor_aggregation(db: Database, cfg: dict):
    pipeline = [
        {"$project": {"_id": 0, "project_id": 1, "author_id": 1}},
        {"$unionWith": {"coll": "issue_comments", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "author_id": 1}}]}},
        {"$unionWith": {"coll": "pull_request_comments", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "author_id": 1}}]}},
        {"$unionWith": {"coll": "pull_request_review_comments", "pipeline": [
            {"$project": {"_id": 0, "project_id": 1, "author_id": "$creator_id"}}]}},
        {"$group": {"_id": {"project_id": "$project_id", "author_id": "$author_id"},
                    "activity_count": {"$sum": 1}}},
        {"$match": {"_id.author_id": {"$ne": None}}},
        {"$sort": {"_id.project_id": 1, "activity_count": -1}},
        {"$group": {"_id": "$_id.project_id",
                    "top_contributors": {"$push": {"author_id": "$_id.author_id", "activity_count": "$activity_count"}}}},
        {"$project": {"_id": 0, "project_id": "$_id",
                      "top_contributors": {"$slice": ["$top_contributors", cfg["top_n"]]}}},
        {"$unwind": "$top_contributors"},
        {"$project": {"_id": 0, "project_id": 1,
                      "author_id": "$top_contributors.author_id",
                      "activity_count": "$top_contributors.activity_count"}},
        {"$sort": {"project_id": 1, "activity_count": -1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


def _power_iteration_pagerank(nodes: set, edges: Counter, damping: float = 0.85,
                              max_iter: int = 50, tol: float = 1e-6) -> dict:
    """PageRank on a weighted undirected graph. edges: Counter[(a, b)] -> weight."""
    if not nodes:
        return {}
    n = len(nodes)
    rank = {node: 1.0 / n for node in nodes}
    adjacency: dict = defaultdict(list)
    for (a, b), w in edges.items():
        adjacency[a].append((b, w))
        adjacency[b].append((a, w))
    out_weight = {node: sum(w for _, w in adjacency[node]) or 1.0 for node in nodes}

    for _ in range(max_iter):
        new_rank = {node: (1 - damping) / n for node in nodes}
        for node in nodes:
            for neighbor, w in adjacency[node]:
                new_rank[neighbor] += damping * rank[node] * (w / out_weight[node])
        delta = sum(abs(new_rank[k] - rank[k]) for k in nodes)
        rank = new_rank
        if delta < tol:
            break
    return rank


# Projects are linked when they share a commit author.
@register("w33", "Project Dependency PageRank (shared-contributor graph)")
def w33_project_pagerank(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"author_id": {"$ne": None}}},
        {"$group": {"_id": "$author_id", "projects": {"$addToSet": "$project_id"}}},
        {"$match": {"$expr": {"$gt": [{"$size": "$projects"}, 1]}}},
        {"$project": {"_id": 0, "projects": 1}},
    ]
    grouped = list(db.commits.aggregate(pipeline, allowDiskUse=True))
    edges: Counter = Counter()
    nodes: set = set()
    for doc in grouped:
        proj_ids = sorted(map(str, doc["projects"]))
        nodes.update(proj_ids)
        for a, b in itertools.combinations(proj_ids, 2):
            edges[(a, b)] += 1
    ranks = _power_iteration_pagerank(nodes, edges)
    return sorted(({"project_id": p, "pagerank": r} for p, r in ranks.items()),
                  key=lambda d: d["pagerank"], reverse=True)


@register("w34", "Core Contributor Identification - Top-5 per Project")
def w34_core_contributor_identification(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"author_id": {"$ne": None}}},
        {"$project": {"project_id": 1, "author_id": 1, "file_count": {"$size": {"$ifNull": ["$files", []]}}}},
        {"$group": {"_id": {"project_id": "$project_id", "author_id": "$author_id"},
                    "commit_count": {"$sum": 1}, "files_modified": {"$sum": "$file_count"}}},
        {"$addFields": {"score": {"$add": ["$commit_count", "$files_modified"]}}},
        {"$sort": {"_id.project_id": 1, "score": -1}},
        {"$group": {"_id": "$_id.project_id", "top_contributors": {"$push": {
            "author_id": "$_id.author_id", "commit_count": "$commit_count",
            "files_modified": "$files_modified", "score": "$score"}}}},
        {"$project": {"_id": 0, "project_id": "$_id", "top_contributors": {"$slice": ["$top_contributors", 5]}}},
        {"$unwind": "$top_contributors"},
        {"$project": {"_id": 0, "project_id": 1,
                      "author_id": "$top_contributors.author_id",
                      "commit_count": "$top_contributors.commit_count",
                      "files_modified": "$top_contributors.files_modified",
                      "score": "$top_contributors.score"}},
        {"$sort": {"project_id": 1, "score": -1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


@register("w36", "Contribution Coverage Gap Analysis ($setDifference)")
def w36_contribution_coverage_gap(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"author_id": {"$ne": None}}},
        {"$project": {"_id": 0, "project_id": 1, "author_id": 1, "src": {"$literal": "commit"}}},
        {"$unionWith": {"coll": "issue_comments", "pipeline": [
            {"$match": {"author_id": {"$ne": None}}},
            {"$project": {"_id": 0, "project_id": 1, "author_id": 1, "src": {"$literal": "issue_comment"}}}]}},
        {"$unionWith": {"coll": "pull_request_comments", "pipeline": [
            {"$match": {"author_id": {"$ne": None}}},
            {"$project": {"_id": 0, "project_id": 1, "author_id": 1, "src": {"$literal": "pr_comment"}}}]}},
        {"$unionWith": {"coll": "pull_request_review_comments", "pipeline": [
            {"$match": {"creator_id": {"$ne": None}}},
            {"$project": {"_id": 0, "project_id": 1, "author_id": "$creator_id", "src": {"$literal": "review_comment"}}}]}},
        {"$group": {
            "_id": "$project_id",
            "all_authors": {"$addToSet": "$author_id"},
            "commit_authors": {"$addToSet": {"$cond": [{"$eq": ["$src", "commit"]}, "$author_id", "$$REMOVE"]}},
        }},
        {"$project": {
            "_id": 0, "project_id": "$_id",
            "non_committer_contributors": {"$setDifference": ["$all_authors", "$commit_authors"]},
        }},
        {"$addFields": {"gap_count": {"$size": "$non_committer_contributors"}}},
        {"$sort": {"gap_count": -1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


# A hash can belong to several commit documents (one per project), so all
# their ids are collected and joined to clone_summaries.
@register("w37", "Cross-Repository Commit Overlap Detection (+ clone evidence)")
def w37_cross_repo_commit_overlap(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"project_id": {"$in": cfg["all_sample_project_ids"]}}},
        {"$group": {"_id": "$revision_hash",
                    "projects": {"$addToSet": "$project_id"},
                    "commit_ids": {"$push": "$_id"}}},
        {"$match": {"$expr": {"$gte": [{"$size": "$projects"}, 2]}}},
        {"$lookup": {"from": "clone_summaries", "localField": "commit_ids",
                     "foreignField": "commit_id", "as": "clone_evidence"}},
        {"$project": {"_id": 0, "revision_hash": "$_id", "projects": 1,
                      "clone_evidence_count": {"$sum": "$clone_evidence.clone_count"}}},
        {"$sort": {"clone_evidence_count": -1}},
        {"$limit": 1000},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


# Authors whose first commit in the project is after project_event_date.
@register("w39", "First-Occurrence Detection - New Contributors After Event")
def w39_first_occurrence_detection(db: Database, cfg: dict):
    pipeline = [
        {"$match": {"project_id": cfg["project_id"], "author_id": {"$ne": None}}},
        {"$group": {"_id": "$author_id", "first_commit_date": {"$min": "$author_date"}}},
        {"$match": {"first_commit_date": {"$gt": cfg["project_event_date"]}}},
        {"$project": {"_id": 0, "author_id": "$_id", "first_commit_date": 1}},
        {"$sort": {"first_commit_date": 1}},
    ]
    return list(db.commits.aggregate(pipeline, allowDiskUse=True))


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
    """Hide the password before printing the URI."""
    if "@" not in uri:
        return uri
    scheme_and_creds, rest = uri.split("@", 1)
    if "://" not in scheme_and_creds or ":" not in scheme_and_creds.split("://", 1)[1]:
        return uri
    scheme, creds = scheme_and_creds.split("://", 1)
    user = creds.split(":", 1)[0]
    return f"{scheme}://{user}:***@{rest}"


def ensure_indexes(db: Database) -> None:
    """
    Create the indexes needed by W37 (clone_summaries.commit_id) and W29
    (files.path) if they are missing. Only runs with --ensure-indexes.
    """
    created = []
    if "commit_id_1" not in db.clone_summaries.index_information():
        db.clone_summaries.create_index([("commit_id", 1)])
        created.append("clone_summaries.commit_id")
    if "path_1" not in db.files.index_information():
        db.files.create_index([("path", 1)])
        created.append("files.path")
    if created:
        print("Created missing indexes: " + ", ".join(created))
    else:
        print("All indexes already exist")


def main():
    parser = argparse.ArgumentParser(description="MongoDB workload latency benchmark")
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
    parser.add_argument("--tls-insecure", action="store_true",
                        help="allow self-signed certificates and hostname mismatch (e.g. SSH tunnel)")
    parser.add_argument("--db", default="benchmark_mongo_s")
    parser.add_argument("--ensure-indexes", action="store_true",
                        help="create missing indexes for W29/W37 before running")
    parser.add_argument("--warmup", type=int, default=2, help="untimed warmup runs per workload")
    parser.add_argument("--runs", type=int, default=30, help="timed runs per workload")
    parser.add_argument("--workloads", default="", help="comma-separated ids, e.g. w01,w07,w18 (default: all)")
    parser.add_argument("--out", default="results", help="output directory for the CSV files")
    parser.add_argument("--params-file", default=None,
                        help="if the file exists, its parameters are used; otherwise the "
                             "bootstrapped parameters are written to it")
    args = parser.parse_args()

    uri = build_mongo_uri(args)
    client = MongoClient(uri)
    db = client[args.db]

    print(f"Connecting to {_redact_uri(uri)} / db={args.db}")
    if args.ensure_indexes:
        ensure_indexes(db)
    cfg = bootstrap_config(db)

    params_path = Path(args.params_file) if args.params_file else None
    if params_path and params_path.exists():
        overrides = load_params(params_path)
        cfg.update(overrides)
        print(f"  loaded {len(overrides)} parameters from {params_path}")
    elif params_path:
        dump_params(cfg, params_path)
        print(f"  wrote parameters to {params_path}")

    print(f"  projects: {cfg['all_sample_project_ids'][:3]}{'...' if len(cfg['all_sample_project_ids']) > 3 else ''}"
          f"  (n={len(cfg['all_sample_project_ids'])})")
    print(f"  project_id: {cfg['project_id']}")
    print(f"  date range: {cfg['min_date']} .. {cfg['max_date']}")
    print(f"  project_event_date: {cfg['project_event_date']}")
    print(f"  sample_revision_hash: {cfg['sample_revision_hash']}")

    selected = WORKLOADS
    if args.workloads.strip():
        wanted = {w.strip() for w in args.workloads.split(",") if w.strip()}
        selected = [w for w in WORKLOADS if w["id"] in wanted]
        missing = wanted - {w["id"] for w in selected}
        if missing:
            print(f"  unknown workload ids ignored: {sorted(missing)}")

    print(f"Running {len(selected)} workloads, warmup={args.warmup}, runs={args.runs}\n")
    rows = run_benchmark(selected, db, cfg, args.warmup, args.runs)

    out_dir = Path(args.out)
    raw_path = out_dir / "mongodb_raw_results.csv"
    summary_path = out_dir / "mongodb_summary_results.csv"
    write_csv(rows, raw_path)
    write_summary_csv(rows, summary_path)
    print(f"\nWrote {raw_path} and {summary_path}")


if __name__ == "__main__":
    main()
