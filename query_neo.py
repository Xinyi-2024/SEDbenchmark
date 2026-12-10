#!/usr/bin/env python3
"""
Neo4j query-latency benchmark for the software evolution workloads.

Runs against the graph written by load_neo.py. Timing, CSV output and CLI
options match query_mdb.py and query_pg.py. 25 workloads: W8 is left out
because the graph cannot answer it (see the note at W8).

Graph schema:
    Nodes: Project, Commit, Branch, Tag, File, FileAction, Hunk, Issue,
           IssueComment, Event, PullRequest, PRComment, PRReview,
           PRReviewComment, CloneSummary
    Edges: BELONGS_TO, PARENT_OF, MODIFIES, OF_FILE, HAS_HUNK,
           HAS_CLONE_SUMMARY, POINTS_TO, LINKED_TO, HAS_COMMENT, HAS_EVENT,
           HAS_REVIEW, HAS_REVIEW_COMMENT, IN_REPLY_TO

Requires Neo4j 5.23 or later for the CALL () { ... } / CALL (x) { ... }
subquery syntax (the benchmark was run on 5.26). W20 needs the pullRequestFT
fulltext index created by load_neo.py.

Notes on equivalence with the other two scripts:
  - author_id / creator_id are plain string properties used as grouping keys.
  - Date parameters are passed as naive Python datetimes, which the driver
    sends as LocalDateTime, the same type the loader stored.
  - Durations in hours use duration.inSeconds(...).seconds / 3600.0, because
    duration.between(...).hours ignores whole days.
  - Independent OPTIONAL MATCH branches (W21, W28, W36) are placed in
    separate CALL subqueries to avoid a cartesian product.
  - W3, W7, W27, W33 finish in Python inside the timed function.
  - W20 uses the fulltext index (whole-word matching), like $text in MongoDB.

Usage:
    export NEO4J_PASSWORD='...'
    python query_neo.py --warmup 2 --runs 10 --out results/
    python query_neo.py --workloads w01,w07,w18
"""

from __future__ import annotations

import argparse
import csv
import itertools
import os
import statistics
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from neo4j import GraphDatabase
from neo4j.time import DateTime as Neo4jDateTime

CONFIG_OVERRIDES: dict = {}


def _to_py_dt(v):
    """Neo4j DateTime or ISO string -> UTC-aware Python datetime."""
    if v is None:
        return None

    if isinstance(v, Neo4jDateTime):
        return v.to_native().replace(tzinfo=timezone.utc)

    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)

    if isinstance(v, str):
        return datetime.fromisoformat(v.replace("Z", "+00:00"))

    return v


def bootstrap_config(driver) -> dict:
    """Pick sample parameters from the loaded graph."""
    cfg: dict = {}
    with driver.session() as s:
        # all projects sorted by name, so the slices match the other scripts
        rows = s.run("""
            MATCH (p:Project)
            RETURN p.name AS name
            ORDER BY p.name
        """).data()
        cfg["all_sample_project_names"] = [r["name"] for r in rows]
        cfg["project_names"] = cfg["all_sample_project_names"][:5]
        cfg["competitor_project_names"] = cfg["all_sample_project_names"][:2]
        cfg["project_pair"] = cfg["all_sample_project_names"][:2]

        # single-project workloads use the project with the most commits
        row = s.run("""
            MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
            RETURN p.name AS name, count(c) AS commit_count
            ORDER BY commit_count DESC, name
            LIMIT 1
        """).single()
        cfg["project_name"] = row["name"] if row else (
            cfg["all_sample_project_names"][0] if cfg["all_sample_project_names"] else None)

        # global date range, used by the multi-project workload W1
        row = s.run("""
            MATCH (c:Commit)
            RETURN min(c.author_date) AS mn, max(c.author_date) AS mx
        """).single()
        cfg["min_date"] = _to_py_dt(row["mn"]) if row else datetime(2015, 1, 1, tzinfo=timezone.utc)
        cfg["max_date"] = _to_py_dt(row["mx"]) if row else datetime(2025, 1, 1, tzinfo=timezone.utc)

        span = cfg["max_date"] - cfg["min_date"]
        cfg["window_start"] = cfg["min_date"]
        cfg["window_end"] = cfg["max_date"]
        cfg["event_date"] = cfg["min_date"] + span / 2
        cfg["event_window_delta"] = timedelta(days=90)

        # date range and event date of the selected project (W5, W39)
        row = s.run("""
            MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
            RETURN min(c.author_date) AS mn, max(c.author_date) AS mx
        """, pname=cfg["project_name"]).single()
        cfg["project_min_date"] = (_to_py_dt(row["mn"]) if row and row["mn"] is not None
                                   else cfg["min_date"])
        cfg["project_max_date"] = (_to_py_dt(row["mx"]) if row and row["mx"] is not None
                                   else cfg["max_date"])

        # Median commit date, computed with count + SKIP (n-1)//2 like
        # query_mdb.py. percentileDisc() is meant for numbers, not dates.
        row = s.run("""
            MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
            WHERE c.author_date IS NOT NULL
            RETURN count(c) AS n
        """, pname=cfg["project_name"]).single()
        n_dated = row["n"] if row else 0
        median_date = None
        if n_dated:
            row = s.run("""
                MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
                WHERE c.author_date IS NOT NULL
                RETURN c.author_date AS d
                ORDER BY d
                SKIP $skip LIMIT 1
            """, pname=cfg["project_name"], skip=(n_dated - 1) // 2).single()
            median_date = _to_py_dt(row["d"]) if row else None
        if median_date is not None:
            cfg["project_event_date"] = median_date
        else:
            project_span = cfg["project_max_date"] - cfg["project_min_date"]
            cfg["project_event_date"] = cfg["project_min_date"] + project_span / 2

        # W18 start commit: smallest hash with at least one PARENT_OF edge
        # (the loader only creates the edge when the parent exists)
        row = s.run("""
            MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
            WHERE (c)<-[:PARENT_OF]-()
            RETURN c.revision_hash AS h
            ORDER BY h
            LIMIT 1
        """, pname=cfg["project_name"]).single()
        cfg["sample_revision_hash"] = row["h"] if row else None

        cfg["tf_extension"] = "tf"
        cfg["path_prefixes"] = [".github/workflows/", "src/test/"]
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


def _error_detail(exc: Exception) -> str:
    # neo4j driver errors keep the server message in .message/.code, so
    # repr(exc) is often just "CypherSyntaxError()"
    for attr in ("message", "code"):
        val = getattr(exc, attr, None)
        if val:
            return f"{type(exc).__name__}: {val}"
    s = str(exc)
    if s:
        return f"{type(exc).__name__}: {s}"
    return repr(exc)


def run_benchmark(workloads, driver, cfg, warmup, runs):
    rows = []
    for wl in workloads:
        wid, title, fn = wl["id"], wl["title"], wl["fn"]
        print(f"[{wid}] {title}")
        try:
            for _ in range(warmup):
                fn(driver, cfg)
        except Exception as exc:
            detail = _error_detail(exc)
            print(f"    warmup failed: {detail}, skipping")
            rows.append({"workload_id": wid, "title": title, "run": -1,
                         "latency_ms": None, "n_results": None, "error": detail})
            continue
        for run_idx in range(runs):
            try:
                latency_ms, result = time_call(fn, driver, cfg)
                n_results = len(result) if hasattr(result, "__len__") else None
                rows.append({"workload_id": wid, "title": title, "run": run_idx,
                             "latency_ms": latency_ms, "n_results": n_results, "error": ""})
            except Exception as exc:
                rows.append({"workload_id": wid, "title": title, "run": run_idx,
                             "latency_ms": None, "n_results": None, "error": _error_detail(exc)})
        ok = [r["latency_ms"] for r in rows if r["workload_id"] == wid and r["latency_ms"] is not None]
        if ok:
            print(f"    mean={statistics.mean(ok):.2f}ms  median={statistics.median(ok):.2f}ms  "
                  f"min={min(ok):.2f}ms  max={max(ok):.2f}ms  n={len(ok)}")
        else:
            print("    no successful runs")
    return rows


def write_csv(rows, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["workload_id", "title", "run", "latency_ms", "n_results", "error"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_summary_csv(rows, path: Path):
    by_wid: dict[str, list[float]] = defaultdict(list)
    titles: dict[str, str] = {}
    for r in rows:
        if r["latency_ms"] is not None:
            by_wid[r["workload_id"]].append(r["latency_ms"])
        titles[r["workload_id"]] = r["title"]
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["workload_id", "title", "n", "mean_ms", "median_ms",
                         "stdev_ms", "min_ms", "max_ms", "p95_ms"])
        for wid, lat in sorted(by_wid.items()):
            lat_s = sorted(lat)
            p95 = lat_s[int(0.95 * (len(lat_s) - 1))] if lat_s else None
            writer.writerow([
                wid, titles[wid], len(lat),
                f"{statistics.mean(lat):.3f}", f"{statistics.median(lat):.3f}",
                f"{statistics.stdev(lat):.3f}" if len(lat) > 1 else "0",  # sample stdev
                f"{min(lat):.3f}", f"{max(lat):.3f}",
                f"{p95:.3f}" if p95 is not None else "",
            ])


WORKLOADS: list[dict] = []


def register(wid: str, title: str):
    def deco(fn):
        WORKLOADS.append({"id": wid, "title": title, "fn": fn})
        return fn
    return deco


def query(driver, cypher: str, **params) -> list[dict]:
    with driver.session() as s:
        return s.run(cypher, **params).data()


@register("w01", "Cross-project Comparative Analysis - Project Interaction")
def w01(driver, cfg):
    return query(driver, """
    CALL () {
        MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
        WHERE p.name IN $project_names
          AND c.author_date >= $window_start AND c.author_date <= $window_end
        RETURN p.name AS project_name, c.author_id AS author_id,
               c.author_date.year AS year,
               c.author_date.month AS month,
               'commits' AS metric
        UNION ALL
        MATCH (i:Issue)-[:BELONGS_TO]->(p:Project)
        WHERE p.name IN $project_names
          AND i.created_at >= $window_start AND i.created_at <= $window_end
        RETURN p.name AS project_name, null AS author_id,
               i.created_at.year AS year,
               i.created_at.month AS month,
               'issues' AS metric
        UNION ALL
        MATCH (pr:PullRequest)-[:BELONGS_TO]->(p:Project)
        WHERE p.name IN $project_names
          AND pr.created_at >= $window_start AND pr.created_at <= $window_end
        RETURN p.name AS project_name, null AS author_id,
               pr.created_at.year AS year,
               pr.created_at.month AS month,
               'prs' AS metric
    }
    RETURN project_name, year, month, metric,
           count(*) AS count,
           count(DISTINCT author_id) AS contributor_count
    ORDER BY project_name, year, month, metric
    """,
    project_names=cfg["competitor_project_names"],
    window_start=cfg["window_start"].replace(tzinfo=None),
    window_end=cfg["window_end"].replace(tzinfo=None))


@register("w02", "Temporal Aggregation - File Evolution Over Time")
def w02(driver, cfg):
    return query(driver, """
    MATCH (fa:FileAction)-[:OF_FILE]->(f:File)
    MATCH (c:Commit)-[:MODIFIES]->(fa)
    WITH f.extension AS extension,
         min(c.author_date).year AS first_year,
         f._id AS file_id
    RETURN extension, first_year, count(DISTINCT file_id) AS distinct_file_count
    ORDER BY first_year, distinct_file_count DESC
    """)


@register("w03", "Dependency Technical Lag - pom.xml modification intervals")
def w03(driver, cfg):
    rows = query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
    MATCH (c)-[:MODIFIES]->(fa:FileAction)-[:OF_FILE]->(f:File)
    WHERE f.path ENDS WITH 'pom.xml'
    RETURN f.path AS path, c.author_date AS author_date
    ORDER BY f.path, c.author_date
    """,
    pname=cfg["project_name"])

    # intervals between consecutive changes (PG uses LAG)
    by_path: dict = defaultdict(list)
    for r in rows:
        by_path[r["path"]].append(_to_py_dt(r["author_date"]))
    result = []
    for path, dates in by_path.items():
        dates.sort()
        for prev, curr in zip(dates, dates[1:]):
            if prev and curr:
                interval_days = (curr - prev).total_seconds() / 86400.0
                result.append({"path": path, "interval_days": interval_days})
    return result


@register("w05", "Time-Window Aggregation - Activity Around Events")
def w05(driver, cfg):
    ed = cfg["project_event_date"].replace(tzinfo=None)
    lo = (cfg["project_event_date"] - cfg["event_window_delta"]).replace(tzinfo=None)
    hi = (cfg["project_event_date"] + cfg["event_window_delta"]).replace(tzinfo=None)
    return query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
    WHERE c.author_date >= $lo AND c.author_date < $hi
    WITH CASE WHEN c.author_date < $ed THEN 'before' ELSE 'after' END AS period,
         c.author_id AS author_id
    RETURN period,
           count(*)                AS commit_count,
           count(DISTINCT author_id) AS contributor_count
    """,
    pname=cfg["project_name"], lo=lo, hi=hi, ed=ed)


@register("w07", "Developer Collaboration Graph - Shared-File Co-edit Pairs")
def w07(driver, cfg):
    # authors are collected per file in Cypher, pairs are built in Python
    # (same split as in the other two scripts)
    rows = query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
    MATCH (c)-[:MODIFIES]->(fa:FileAction)-[:OF_FILE]->(f:File)
    WHERE c.author_id IS NOT NULL
    WITH f._id AS file_id, collect(DISTINCT c.author_id) AS authors
    WHERE size(authors) > 1
    RETURN file_id, authors
    """,
    pname=cfg["project_name"])
    pair_weights: Counter = Counter()
    for r in rows:
        for a, b in itertools.combinations(sorted(r["authors"]), 2):
            pair_weights[(a, b)] += 1
    return [{"author_a": a, "author_b": b, "shared_files": w}
            for (a, b), w in pair_weights.items()]


# W8 (patch propagation) is not implemented for Neo4j. Commit nodes are merged
# on revision_hash, so a hash shared by several projects is a single node with
# a single author_date, and per-project first-seen dates cannot be recovered.


@register("w09", "Time-Windowed Aggregation - Project Activity Evolution")
def w09(driver, cfg):
    return query(driver, """
    CALL () {
        MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               c.author_date.year AS year,
               c.author_date.month AS month,
               c.author_id AS author_id, 'commit' AS type
        UNION ALL
        MATCH (i:Issue)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               i.created_at.year AS year,
               i.created_at.month AS month,
               null AS author_id, 'issue' AS type
        UNION ALL
        MATCH (pr:PullRequest)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               pr.created_at.year AS year,
               pr.created_at.month AS month,
               null AS author_id, 'pr' AS type
    }
    RETURN project_name, year, month,
           count(CASE WHEN type='commit' THEN 1 END)              AS commit_count,
           count(CASE WHEN type='issue'  THEN 1 END)              AS issue_count,
           count(CASE WHEN type='pr'     THEN 1 END)              AS pr_count,
           count(DISTINCT CASE WHEN type='commit' THEN author_id END) AS contributor_count
    ORDER BY project_name, year, month
    """)


@register("w11", "Repository Maintenance Analytics - Per-Project Snapshot")
def w11(driver, cfg):
    return query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
    OPTIONAL MATCH (c)-[:MODIFIES]->(fa:FileAction)
    WITH p.name AS project_name, c._id AS commit_id,
         c.author_id AS author_id, count(fa) AS fa_count
    RETURN project_name,
           count(DISTINCT commit_id)  AS commit_count,
           count(DISTINCT author_id)  AS active_contributor_count,
           sum(fa_count)              AS total_files_changed,
           avg(fa_count)              AS avg_files_per_commit
    ORDER BY commit_count DESC
    """)


@register("w13", "File Editing Evolution - Hot-File Detection")
def w13(driver, cfg):
    return query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
    MATCH (c)-[:MODIFIES]->(fa:FileAction)-[:OF_FILE]->(f:File)
    WITH f._id AS file_id,
         c.author_date.year AS year,
         c.author_date.month AS month,
         fa.lines_added   AS la,
         fa.lines_deleted AS ld
    RETURN file_id, year, month,
           count(*)   AS edit_count,
           sum(la)    AS lines_added,
           sum(ld)    AS lines_deleted
    ORDER BY edit_count DESC
    LIMIT 100
    """,
    pname=cfg["project_name"])


@register("w17", "Pull Request State Filtering")
def w17(driver, cfg):
    return query(driver, """
    MATCH (pr:PullRequest)-[:HAS_REVIEW]->(rv:PRReview)
    WHERE pr.state = 'open' AND rv.state = 'CHANGES_REQUESTED'
    WITH pr, count(rv) AS review_count
    RETURN pr.title AS title, pr.state AS state,
           pr.source_branch AS source_branch, pr.target_branch AS target_branch,
           pr.created_at AS created_at, review_count
    ORDER BY pr.created_at DESC
    LIMIT 500
    """)


@register("w18", "Commit Ancestor Traversal")
def w18(driver, cfg):
    if not cfg.get("sample_revision_hash"):
        return []
    return query(driver, """
    MATCH (start:Commit {revision_hash: $hash})-[:BELONGS_TO]->(p:Project {name: $pname})
    MATCH path = (start)<-[:PARENT_OF*1..50]-(ancestor:Commit)
    RETURN DISTINCT ancestor.revision_hash AS revision_hash,
           ancestor.author_date            AS author_date,
           length(path)                    AS depth
    ORDER BY depth
    """,
    hash=cfg["sample_revision_hash"],
    pname=cfg["project_name"])


@register("w19", "Cross-Entity Correlation - Commit <-> Issue")
def w19(driver, cfg):
    return query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
    MATCH (c)-[:LINKED_TO]->(i:Issue)
    RETURN c.revision_hash AS commit_hash,
           c.author_date   AS author_date,
           i.title         AS issue_title,
           i.status        AS issue_status,
           i.created_at    AS issue_created_at
    LIMIT 2000
    """,
    pname=cfg["project_name"])


def _lucene_or_query(terms: list[str]) -> str:
    """'a OR b OR c' with Lucene special characters escaped."""
    special = set('+-&|!(){}[]^"~*?:\\/')
    escaped = []
    for t in terms:
        escaped.append("".join(("\\" + ch if ch in special else ch) for ch in t))
    return " OR ".join(escaped)


@register("w20", "PR Lifecycle Chain Analysis - Security Update PRs")
def w20(driver, cfg):
    lucene_query = _lucene_or_query(cfg["security_search_terms"])
    return query(driver, """
    CALL db.index.fulltext.queryNodes('pullRequestFT', $luceneQuery) YIELD node AS pr
    OPTIONAL MATCH (pr)-[:HAS_REVIEW]->(rv:PRReview)
    WITH pr,
         min(rv.submitted_at) AS first_review_at,
         max(rv.submitted_at) AS last_review_at,
         count(rv)            AS review_count
    RETURN pr.title AS title, pr.state AS state, pr.created_at AS created_at,
           first_review_at, last_review_at, review_count,
           CASE WHEN first_review_at IS NOT NULL
                THEN duration.inSeconds(pr.created_at, first_review_at).seconds / 3600.0
                ELSE null END AS time_to_first_review_h
    ORDER BY pr.created_at DESC
    LIMIT 500
    """,
    luceneQuery=lucene_query)


@register("w21", "Pull Request First-Response Analysis")
def w21(driver, cfg):
    return query(driver, """
    MATCH (pr:PullRequest)
    CALL (pr) {
        OPTIONAL MATCH (pr)-[:HAS_COMMENT]->(prc:PRComment)
        RETURN collect({ts: prc.created_at, actor: prc.author_id}) AS pr_comment_events
    }
    CALL (pr) {
        OPTIONAL MATCH (pr)-[:HAS_REVIEW]->(rv:PRReview)-[:HAS_REVIEW_COMMENT]->(rvc:PRReviewComment)
        RETURN collect({ts: rvc.created_at, actor: rvc.creator_id}) AS review_comment_events
    }
    WITH pr,
         [x IN pr_comment_events WHERE x.ts IS NOT NULL] +
         [x IN review_comment_events WHERE x.ts IS NOT NULL] AS responses
    WHERE size(responses) > 0
    WITH pr,
         reduce(best = responses[0], r IN responses |
             CASE WHEN r.ts < best.ts THEN r ELSE best END) AS first
    RETURN pr._id AS pull_request_id,
           first.ts    AS first_response_at,
           first.actor AS first_responder_id,
           duration.inSeconds(pr.created_at, first.ts).seconds / 3600.0
               AS time_to_first_response_h
    LIMIT 2000
    """)


@register("w24", "Pull Request Lifecycle Analysis")
def w24(driver, cfg):
    return query(driver, """
    MATCH (pr:PullRequest)
    OPTIONAL MATCH (pr)-[:HAS_REVIEW]->(rv:PRReview)
    WITH pr,
         min(rv.submitted_at) AS first_review_at,
         min(CASE WHEN rv.state = 'APPROVED' THEN rv.submitted_at END) AS approved_at
    RETURN
        avg(CASE WHEN first_review_at IS NOT NULL
                 THEN duration.inSeconds(pr.created_at, first_review_at).seconds / 3600.0
            END) AS avg_time_to_first_review_h,
        avg(CASE WHEN approved_at IS NOT NULL
                 THEN duration.inSeconds(pr.created_at, approved_at).seconds / 3600.0
            END) AS avg_time_to_approval_h,
        count(*) AS pr_count
    """)


@register("w25", "Repository Activity Status Transition")
def w25(driver, cfg):
    return query(driver, """
    CALL () {
        MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               c.author_date.year AS year,
               c.author_date.month AS month
        UNION ALL
        MATCH (i:Issue)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               i.created_at.year AS year,
               i.created_at.month AS month
        UNION ALL
        MATCH (pr:PullRequest)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               pr.created_at.year AS year,
               pr.created_at.month AS month
        UNION ALL
        MATCH (i:Issue)-[:HAS_COMMENT]->(ic:IssueComment)
        MATCH (i)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               ic.created_at.year AS year,
               ic.created_at.month AS month
        UNION ALL
        MATCH (pr:PullRequest)-[:HAS_COMMENT]->(prc:PRComment)
        MATCH (pr)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               prc.created_at.year AS year,
               prc.created_at.month AS month
    }
    WITH project_name, year, month, count(*) AS activity_count
    RETURN project_name, year, month, activity_count,
           CASE WHEN activity_count >= 10 THEN 'active'
                WHEN activity_count >= 1  THEN 'inactive'
                ELSE 'dormant' END AS status
    ORDER BY project_name, year, month
    """)


@register("w26", "Cross-Entity Union Aggregation - Unified Activity Stream")
def w26(driver, cfg):
    return query(driver, """
    CALL () {
        MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               c.author_date.year AS year,
               c.author_date.month AS month,
               'commit' AS type
        UNION ALL
        MATCH (i:Issue)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               i.created_at.year AS year,
               i.created_at.month AS month,
               'issue' AS type
        UNION ALL
        MATCH (pr:PullRequest)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               pr.created_at.year AS year,
               pr.created_at.month AS month,
               'pr' AS type
        UNION ALL
        MATCH (i:Issue)-[:HAS_COMMENT]->(ic:IssueComment)
        MATCH (i)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               ic.created_at.year AS year,
               ic.created_at.month AS month,
               'issue_comment' AS type
        UNION ALL
        MATCH (pr:PullRequest)-[:HAS_COMMENT]->(prc:PRComment)
        MATCH (pr)-[:BELONGS_TO]->(p:Project)
        RETURN p.name AS project_name,
               prc.created_at.year AS year,
               prc.created_at.month AS month,
               'pr_comment' AS type
    }
    RETURN project_name, year, month, type, count(*) AS count
    ORDER BY project_name, year, month, type
    """)


@register("w27", "Large-Scale Commit-Author Join (author_id diversity proxy)")
def w27(driver, cfg):
    per_author = query(driver, """
    MATCH (c:Commit)
    WHERE c.author_id IS NOT NULL
    RETURN c.author_id AS author_id, count(*) AS commit_count
    ORDER BY commit_count DESC
    """)
    total_commits = sum(r["commit_count"] for r in per_author)
    n = len(per_author)
    top_decile_n = max(1, round(n * 0.1))
    top_decile_commits = sum(r["commit_count"] for r in per_author[:top_decile_n])
    top_decile_share = top_decile_commits / total_commits if total_commits else None
    summary = {
        "distinct_author_count": n,
        "total_commits": total_commits,
        "top_decile_author_count": top_decile_n,
        "top_decile_commit_share": top_decile_share,
    }
    return [summary] + per_author[:50]


# reduce() removes duplicates and nulls (no APOC needed)
@register("w28", "Issue Full-Context Retrieval - Locked vs Non-locked")
def w28(driver, cfg):
    return query(driver, """
    MATCH (i:Issue)-[:BELONGS_TO]->(p:Project {name: $pname})
    CALL (i) {
        OPTIONAL MATCH (i)-[:HAS_COMMENT]->(ic:IssueComment)
        RETURN count(DISTINCT ic)             AS comment_count,
               collect(DISTINCT ic.author_id) AS comment_authors
    }
    CALL (i) {
        OPTIONAL MATCH (i)-[:HAS_EVENT]->(e:Event)
        RETURN collect(DISTINCT e.author_id)                 AS event_actors,
               any(ev IN collect(e) WHERE ev.status = 'locked') AS is_locked
    }
    WITH is_locked,
         comment_count,
         size(reduce(acc = [], x IN (comment_authors + event_actors) |
              CASE WHEN x IS NULL OR x IN acc THEN acc ELSE acc + x END)) AS participant_count
    RETURN is_locked,
           avg(comment_count)     AS avg_comment_count,
           avg(participant_count) AS avg_participant_count,
           count(*)               AS issue_count
    """,
    pname=cfg["project_name"])


@register("w29", "Repository File-Path Query")
def w29(driver, cfg):
    prefixes = cfg["path_prefixes"]
    return query(driver, """
    MATCH (f:File)-[:BELONGS_TO]->(p:Project)
    WHERE any(prefix IN $prefixes WHERE f.path STARTS WITH prefix)
    WITH p.name AS project_name, f.path AS path
    ORDER BY project_name, path
    RETURN project_name,
           count(*)                    AS matching_file_count,
           collect(path)[..5]          AS sample_paths
    ORDER BY matching_file_count DESC
    """,
    prefixes=prefixes)


@register("w31", "Multi-Event Contributor Aggregation - Top-N per Project")
def w31(driver, cfg):
    top_n = cfg["top_n"]
    return query(driver, """
    CALL () {
        MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
        WHERE c.author_id IS NOT NULL
        RETURN p.name AS project_name, c.author_id AS author_id
        UNION ALL
        MATCH (i:Issue)-[:HAS_COMMENT]->(ic:IssueComment)
        MATCH (i)-[:BELONGS_TO]->(p:Project)
        WHERE ic.author_id IS NOT NULL
        RETURN p.name AS project_name, ic.author_id AS author_id
        UNION ALL
        MATCH (pr:PullRequest)-[:HAS_COMMENT]->(prc:PRComment)
        MATCH (pr)-[:BELONGS_TO]->(p:Project)
        WHERE prc.author_id IS NOT NULL
        RETURN p.name AS project_name, prc.author_id AS author_id
        UNION ALL
        MATCH (pr:PullRequest)-[:HAS_REVIEW]->(rv:PRReview)-[:HAS_REVIEW_COMMENT]->(rvc:PRReviewComment)
        MATCH (pr)-[:BELONGS_TO]->(p:Project)
        WHERE rvc.creator_id IS NOT NULL
        RETURN p.name AS project_name, rvc.creator_id AS author_id
    }
    WITH project_name, author_id, count(*) AS activity_count
    ORDER BY project_name, activity_count DESC
    WITH project_name,
         collect({author_id: author_id, activity_count: activity_count})[..$top_n]
             AS top_contributors
    UNWIND top_contributors AS tc
    RETURN project_name,
           tc.author_id      AS author_id,
           tc.activity_count AS activity_count
    ORDER BY project_name, activity_count DESC
    """,
    top_n=top_n)


def _power_iteration_pagerank(nodes, edges, damping=0.85, max_iter=50, tol=1e-6):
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


# shared-contributor edges from Cypher, PageRank in Python (as in query_mdb.py)
@register("w33", "Project Dependency PageRank (shared-contributor graph)")
def w33(driver, cfg):
    rows = query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
    WHERE c.author_id IS NOT NULL
    WITH c.author_id AS author_id, collect(DISTINCT p.name) AS projects
    WHERE size(projects) > 1
    RETURN author_id, projects
    """)
    edges: Counter = Counter()
    nodes: set = set()
    for r in rows:
        proj_names = sorted(r["projects"])
        nodes.update(proj_names)
        for a, b in itertools.combinations(proj_names, 2):
            edges[(a, b)] += 1
    ranks = _power_iteration_pagerank(nodes, edges)
    return sorted(
        ({"project_name": p, "pagerank": r} for p, r in ranks.items()),
        key=lambda d: d["pagerank"], reverse=True
    )


@register("w34", "Core Contributor Identification - Top-5 per Project")
def w34(driver, cfg):
    return query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
    WHERE c.author_id IS NOT NULL
    OPTIONAL MATCH (c)-[:MODIFIES]->(fa:FileAction)
    WITH p.name AS project_name, c.author_id AS author_id,
         count(DISTINCT c._id) AS commit_count,
         count(fa)             AS files_modified
    WITH project_name, author_id, commit_count, files_modified,
         commit_count + files_modified AS score
    ORDER BY project_name, score DESC
    WITH project_name,
         collect({author_id: author_id, commit_count: commit_count,
                  files_modified: files_modified, score: score})[..5]
             AS top_contributors
    UNWIND top_contributors AS tc
    RETURN project_name,
           tc.author_id      AS author_id,
           tc.commit_count   AS commit_count,
           tc.files_modified AS files_modified,
           tc.score          AS score
    ORDER BY project_name, score DESC
    """)


@register("w36", "Contribution Coverage Gap Analysis")
def w36(driver, cfg):
    return query(driver, """
    MATCH (p:Project)
    OPTIONAL MATCH (c:Commit)-[:BELONGS_TO]->(p)
    WITH p, collect(DISTINCT c.author_id) AS commit_authors

    CALL (p) {
        MATCH (i:Issue)-[:BELONGS_TO]->(p)
        OPTIONAL MATCH (i)-[:HAS_COMMENT]->(ic:IssueComment)
        RETURN collect(DISTINCT ic.author_id) AS issue_comment_authors
    }
    CALL (p) {
        MATCH (pr:PullRequest)-[:BELONGS_TO]->(p)
        OPTIONAL MATCH (pr)-[:HAS_COMMENT]->(prc:PRComment)
        RETURN collect(DISTINCT prc.author_id) AS pr_comment_authors
    }
    CALL (p) {
        MATCH (pr:PullRequest)-[:BELONGS_TO]->(p)
        OPTIONAL MATCH (pr)-[:HAS_REVIEW]->(rv:PRReview)-[:HAS_REVIEW_COMMENT]->(rvc:PRReviewComment)
        RETURN collect(DISTINCT rvc.creator_id) AS review_comment_authors
    }

    WITH p.name AS project_name, commit_authors,
         issue_comment_authors + pr_comment_authors + review_comment_authors AS other_authors
    WITH project_name, commit_authors,
         reduce(acc = [], x IN other_authors |
              CASE WHEN x IS NULL OR x IN acc THEN acc ELSE acc + x END) AS distinct_other_authors
    WITH project_name,
         [a IN distinct_other_authors WHERE NOT a IN commit_authors]
             AS non_committer_contributors
    RETURN project_name,
           size(non_committer_contributors) AS gap_count,
           non_committer_contributors
    ORDER BY gap_count DESC
    """)


# A shared hash is one Commit node, but it gets one CloneSummary per source
# commit document, so clone_count is summed over all of them.
@register("w37", "Cross-Repository Commit Overlap Detection (+ clone evidence)")
def w37(driver, cfg):
    return query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project)
    WHERE p.name IN $project_names
    WITH c, collect(DISTINCT p.name) AS projects
    WHERE size(projects) >= 2
    OPTIONAL MATCH (c)-[:HAS_CLONE_SUMMARY]->(cs:CloneSummary)
    WITH c.revision_hash AS revision_hash, projects,
         sum(coalesce(cs.clone_count, 0)) AS clone_evidence_count
    RETURN revision_hash, projects, clone_evidence_count
    ORDER BY clone_evidence_count DESC
    LIMIT 1000
    """,
    project_names=cfg["all_sample_project_names"])


@register("w39", "First-Occurrence Detection - New Contributors After Event")
def w39(driver, cfg):
    return query(driver, """
    MATCH (c:Commit)-[:BELONGS_TO]->(p:Project {name: $pname})
    WHERE c.author_id IS NOT NULL
    WITH c.author_id AS author_id, min(c.author_date) AS first_commit_date
    WHERE first_commit_date > $event_date
    RETURN author_id, first_commit_date
    ORDER BY first_commit_date
    """,
    pname=cfg["project_name"],
    event_date=cfg["project_event_date"].replace(tzinfo=None))


def main():
    parser = argparse.ArgumentParser(description="Neo4j workload latency benchmark")
    parser.add_argument("--uri", default="bolt://localhost:7687")
    parser.add_argument("--user", default="neo4j")
    parser.add_argument("--password", default=os.environ.get("NEO4J_PASSWORD"))
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--workloads", default="",
                        help="comma-separated ids, e.g. w01,w07,w18 (default: all)")
    parser.add_argument("--out", default="results",
                        help="output directory for the CSV files")
    args = parser.parse_args()

    if not args.password:
        raise SystemExit("No password given. Use --password or set NEO4J_PASSWORD.")

    print(f"Connecting to {args.uri}")
    driver = GraphDatabase.driver(args.uri, auth=(args.user, args.password))

    cfg = bootstrap_config(driver)
    print(f"  projects: {cfg['all_sample_project_names'][:3]}"
          f"{'...' if len(cfg['all_sample_project_names']) > 3 else ''}")
    print(f"  date range: {cfg['min_date']} .. {cfg['max_date']}")
    print(f"  sample_revision_hash: {cfg['sample_revision_hash']}")

    selected = WORKLOADS
    if args.workloads.strip():
        wanted = {w.strip() for w in args.workloads.split(",") if w.strip()}
        selected = [w for w in WORKLOADS if w["id"] in wanted]
        missing = wanted - {w["id"] for w in selected}
        if missing:
            print(f"  unknown workload ids ignored: {sorted(missing)}")

    print(f"\nRunning {len(selected)} workloads, warmup={args.warmup}, runs={args.runs}\n")
    rows = run_benchmark(selected, driver, cfg, args.warmup, args.runs)

    driver.close()

    out_dir = Path(args.out)
    raw_path = out_dir / "neo4j_raw_results.csv"
    summary_path = out_dir / "neo4j_summary_results.csv"
    write_csv(rows, raw_path)
    write_summary_csv(rows, summary_path)
    print(f"\nWrote {raw_path} and {summary_path}")


if __name__ == "__main__":
    main()
