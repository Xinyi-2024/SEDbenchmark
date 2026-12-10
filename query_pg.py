#!/usr/bin/env python3
"""
PostgreSQL query-latency benchmark for the software evolution workloads.

Runs against the schema written by load_pg.py (ObjectIds stored as
VARCHAR(24)). Timing, CSV output and CLI options match query_mdb.py and
query_neo.py. All 26 workloads are included.

Notes on equivalence with the other two scripts:
  - W8 is kept here. Unlike Neo4j, every source commit document is its own
    row, so per-project first-seen dates of a shared hash are preserved.
  - W18 follows commit_parents.parent_commit_id, which the loader resolved
    per vcs_system, and returns ancestors only (depth > 0), like Neo4j.
  - W20 uses the GIN full-text index (whole-word matching), so result counts
    can differ slightly from the MongoDB $text and Neo4j Lucene indexes.
  - W28 uses COALESCE so that issues without comments, participants or
    events are counted as 0 / not locked, as in Neo4j and MongoDB.
  - W7, W27, W33 finish in Python inside the timed function.

Usage:
    export PG_PASSWORD='...'
    python query_pg.py --warmup 2 --runs 10 --out results/
    python query_pg.py --host localhost --port 5432 --db benchmark_pg_s
    python query_pg.py --workloads w01,w07,w18
"""

from __future__ import annotations

import argparse
import csv
import itertools
import os
import re
import statistics
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

CONFIG_OVERRIDES: dict = {}


def bootstrap_config(conn) -> dict:
    """Pick sample parameters from the loaded data."""
    cfg: dict = {}
    with conn.cursor(row_factory=dict_row) as cur:
        # all projects sorted by name, so the slices match the other scripts
        cur.execute("SELECT id, name FROM projects ORDER BY name")
        rows = cur.fetchall()
        cfg["all_sample_project_ids"] = [r["id"] for r in rows]
        cfg["project_ids"] = cfg["all_sample_project_ids"][:5]
        cfg["competitor_project_ids"] = cfg["all_sample_project_ids"][:2]
        cfg["project_pair"] = cfg["all_sample_project_ids"][:2]

        # single-project workloads use the project with the most commits,
        # ties broken by name
        cur.execute("""
            SELECT c.project_id AS id, COUNT(*) AS commit_count
            FROM commits c
            JOIN projects p ON p.id = c.project_id
            GROUP BY c.project_id, p.name
            ORDER BY commit_count DESC, p.name
            LIMIT 1
        """)
        row = cur.fetchone()
        cfg["project_id"] = (row["id"] if row else
                             (cfg["all_sample_project_ids"][0]
                              if cfg["all_sample_project_ids"] else None))

        # global date range, used by the multi-project workload W1
        cur.execute("SELECT MIN(author_date) AS mn, MAX(author_date) AS mx FROM commits")
        bounds = cur.fetchone()
        cfg["min_date"] = bounds["mn"] or datetime(2015, 1, 1, tzinfo=timezone.utc)
        cfg["max_date"] = bounds["mx"] or datetime(2025, 1, 1, tzinfo=timezone.utc)

        span = cfg["max_date"] - cfg["min_date"]
        cfg["window_start"] = cfg["min_date"]
        cfg["window_end"] = cfg["max_date"]
        cfg["event_date"] = cfg["min_date"] + span / 2
        cfg["event_window_delta"] = timedelta(days=90)

        # date range and median commit date of the selected project (W5, W39)
        cur.execute("""
            SELECT MIN(author_date) AS mn, MAX(author_date) AS mx
            FROM commits
            WHERE project_id = %s
        """, (cfg["project_id"],))
        prow = cur.fetchone()
        cfg["project_min_date"] = prow["mn"] if prow and prow["mn"] is not None else cfg["min_date"]
        cfg["project_max_date"] = prow["mx"] if prow and prow["mx"] is not None else cfg["max_date"]

        cur.execute("""
            SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY author_date) AS median_date
            FROM commits
            WHERE project_id = %s
        """, (cfg["project_id"],))
        mrow = cur.fetchone()
        median_date = mrow["median_date"] if mrow else None
        if median_date is not None:
            cfg["project_event_date"] = median_date
        else:
            project_span = cfg["project_max_date"] - cfg["project_min_date"]
            cfg["project_event_date"] = cfg["project_min_date"] + project_span / 2

        # W18 start commit: smallest hash with at least one resolved parent
        cur.execute("""
            SELECT c.revision_hash FROM commits c
            JOIN commit_parents cp ON cp.commit_id = c.id
            WHERE c.project_id = %s
              AND cp.parent_commit_id IS NOT NULL
            ORDER BY c.revision_hash
            LIMIT 1
        """, (cfg["project_id"],))
        row = cur.fetchone()
        cfg["sample_revision_hash"] = row["revision_hash"] if row else None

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


def run_benchmark(workloads, conn, cfg, warmup, runs):
    rows = []
    for wl in workloads:
        wid, title, fn = wl["id"], wl["title"], wl["fn"]
        print(f"[{wid}] {title}")
        try:
            for _ in range(warmup):
                fn(conn, cfg)
        except Exception as exc:
            print(f"    warmup failed: {exc!r}, skipping")
            rows.append({"workload_id": wid, "title": title, "run": -1,
                         "latency_ms": None, "n_results": None, "error": str(exc)})
            continue
        for run_idx in range(runs):
            try:
                latency_ms, result = time_call(fn, conn, cfg)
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


def fetch(conn, sql: str, params=()) -> list[dict]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, params)
        return cur.fetchall()


@register("w01", "Cross-project Comparative Analysis - Project Interaction")
def w01(conn, cfg):
    sql = """
    WITH activity AS (
        SELECT project_id, author_id,
               EXTRACT(YEAR FROM author_date)::int  AS year,
               EXTRACT(MONTH FROM author_date)::int AS month,
               'commits' AS metric
        FROM commits
        WHERE project_id = ANY(%s)
          AND author_date BETWEEN %s AND %s
        UNION ALL
        SELECT project_id, NULL,
               EXTRACT(YEAR FROM created_at)::int,
               EXTRACT(MONTH FROM created_at)::int,
               'issues'
        FROM issues
        WHERE project_id = ANY(%s)
          AND created_at BETWEEN %s AND %s
        UNION ALL
        SELECT project_id, NULL,
               EXTRACT(YEAR FROM created_at)::int,
               EXTRACT(MONTH FROM created_at)::int,
               'prs'
        FROM pull_requests
        WHERE project_id = ANY(%s)
          AND created_at BETWEEN %s AND %s
    )
    SELECT project_id, year, month, metric,
           COUNT(*)                                    AS count,
           COUNT(DISTINCT CASE WHEN metric='commits' THEN author_id END) AS contributor_count
    FROM activity
    GROUP BY project_id, year, month, metric
    ORDER BY project_id, year, month, metric
    """
    p = cfg["competitor_project_ids"]
    s, e = cfg["window_start"], cfg["window_end"]
    return fetch(conn, sql, (p, s, e, p, s, e, p, s, e))


@register("w02", "Temporal Aggregation - File Evolution Over Time")
def w02(conn, cfg):
    sql = """
    WITH first_touch AS (
        SELECT fa.file_id,
               f.extension,
               EXTRACT(YEAR FROM MIN(c.author_date))::int AS first_year
        FROM file_actions fa
        JOIN commits c ON c.id = fa.commit_id
        JOIN files   f ON f.id = fa.file_id
        GROUP BY fa.file_id, f.extension
    )
    SELECT extension, first_year, COUNT(*) AS distinct_file_count
    FROM first_touch
    GROUP BY extension, first_year
    ORDER BY first_year, distinct_file_count DESC
    """
    return fetch(conn, sql)


@register("w03", "Dependency Technical Lag - pom.xml modification intervals")
def w03(conn, cfg):
    sql = """
    WITH pom_touches AS (
        SELECT fa.file_path AS path,
               c.author_date
        FROM file_actions fa
        JOIN commits c ON c.id = fa.commit_id
        JOIN files   f ON f.id = fa.file_id
        WHERE c.project_id = %s
          AND f.path LIKE '%%pom.xml'
        ORDER BY fa.file_path, c.author_date
    ),
    lagged AS (
        SELECT path, author_date,
               LAG(author_date) OVER (PARTITION BY path ORDER BY author_date) AS prev_date
        FROM pom_touches
    )
    SELECT path,
           EXTRACT(EPOCH FROM (author_date - prev_date))/86400.0 AS interval_days
    FROM lagged
    WHERE prev_date IS NOT NULL
    ORDER BY path, author_date
    """
    return fetch(conn, sql, (cfg["project_id"],))


@register("w05", "Time-Window Aggregation - Activity Around Events")
def w05(conn, cfg):
    # half-open window [lo, hi), as in the other two scripts
    sql = """
    SELECT CASE WHEN author_date < %s THEN 'before' ELSE 'after' END AS period,
           COUNT(*)                   AS commit_count,
           COUNT(DISTINCT author_id)  AS contributor_count
    FROM commits
    WHERE project_id = %s
      AND author_date >= %s
      AND author_date <  %s
    GROUP BY period
    """
    ed = cfg["project_event_date"]
    delta = cfg["event_window_delta"]
    return fetch(conn, sql, (ed, cfg["project_id"], ed - delta, ed + delta))


@register("w07", "Developer Collaboration Graph - Shared-File Co-edit Pairs")
def w07(conn, cfg):
    sql = """
    SELECT fa.file_id, array_agg(DISTINCT c.author_id) AS authors
    FROM file_actions fa
    JOIN commits c ON c.id = fa.commit_id
    WHERE c.project_id = %s
      AND c.author_id IS NOT NULL
    GROUP BY fa.file_id
    HAVING COUNT(DISTINCT c.author_id) > 1
    """
    rows = fetch(conn, sql, (cfg["project_id"],))
    pair_weights: Counter = Counter()
    for row in rows:
        authors = sorted(str(a) for a in row["authors"] if a)
        for a, b in itertools.combinations(authors, 2):
            pair_weights[(a, b)] += 1
    return [{"author_a": a, "author_b": b, "shared_files": w}
            for (a, b), w in pair_weights.items()]


@register("w08", "Temporal Propagation Analysis - Cross-Repo Patch Delay")
def w08(conn, cfg):
    sql = """
    WITH per_project AS (
        SELECT revision_hash, project_id, MIN(author_date) AS first_seen
        FROM commits
        WHERE project_id = ANY(%s)
        GROUP BY revision_hash, project_id
    ),
    multi AS (
        SELECT revision_hash,
               MIN(first_seen) AS upstream_date,
               MAX(first_seen) AS downstream_date
        FROM per_project
        GROUP BY revision_hash
        HAVING COUNT(DISTINCT project_id) > 1
    )
    SELECT revision_hash,
           upstream_date, downstream_date,
           EXTRACT(EPOCH FROM (downstream_date - upstream_date))/86400.0 AS propagation_delay_days
    FROM multi
    ORDER BY propagation_delay_days DESC
    LIMIT 500
    """
    return fetch(conn, sql, (cfg["all_sample_project_ids"],))


@register("w09", "Time-Windowed Aggregation - Project Activity Evolution")
def w09(conn, cfg):
    sql = """
    WITH activity AS (
        SELECT project_id, author_id,
               EXTRACT(YEAR FROM author_date)::int  AS year,
               EXTRACT(MONTH FROM author_date)::int AS month,
               'commit' AS type,
               1 AS file_count
        FROM commits
        UNION ALL
        SELECT project_id, NULL, EXTRACT(YEAR FROM created_at)::int,
               EXTRACT(MONTH FROM created_at)::int, 'issue', 0
        FROM issues
        UNION ALL
        SELECT project_id, NULL, EXTRACT(YEAR FROM created_at)::int,
               EXTRACT(MONTH FROM created_at)::int, 'pr', 0
        FROM pull_requests
    )
    SELECT project_id, year, month,
           COUNT(*) FILTER (WHERE type='commit')         AS commit_count,
           COUNT(*) FILTER (WHERE type='issue')          AS issue_count,
           COUNT(*) FILTER (WHERE type='pr')             AS pr_count,
           COUNT(DISTINCT CASE WHEN type='commit' THEN author_id END) AS contributor_count
    FROM activity
    GROUP BY project_id, year, month
    ORDER BY project_id, year, month
    """
    return fetch(conn, sql)


# aggregated per commit first, so the file_actions join does not inflate
# the commit count
@register("w11", "Repository Maintenance Analytics - Per-Project Snapshot")
def w11(conn, cfg):
    sql = """
    WITH per_commit AS (
        SELECT c.project_id,
               c.id AS commit_id,
               c.author_id,
               COUNT(fa.id) AS fa_count
        FROM commits c
        LEFT JOIN file_actions fa ON fa.commit_id = c.id
        GROUP BY c.project_id, c.id, c.author_id
    )
    SELECT project_id,
           COUNT(*)                  AS commit_count,
           COUNT(DISTINCT author_id) AS active_contributor_count,
           SUM(fa_count)             AS total_files_changed,
           AVG(fa_count)             AS avg_files_per_commit
    FROM per_commit
    GROUP BY project_id
    ORDER BY commit_count DESC
    """
    return fetch(conn, sql)


@register("w13", "File Editing Evolution - Hot-File Detection")
def w13(conn, cfg):
    sql = """
    SELECT fa.file_id,
           EXTRACT(YEAR FROM c.author_date)::int  AS year,
           EXTRACT(MONTH FROM c.author_date)::int AS month,
           COUNT(*)           AS edit_count,
           SUM(fa.lines_added)   AS lines_added,
           SUM(fa.lines_deleted) AS lines_deleted
    FROM file_actions fa
    JOIN commits c ON c.id = fa.commit_id
    WHERE c.project_id = %s
    GROUP BY fa.file_id, year, month
    ORDER BY edit_count DESC
    LIMIT 100
    """
    return fetch(conn, sql, (cfg["project_id"],))


@register("w17", "Pull Request State Filtering")
def w17(conn, cfg):
    sql = """
    SELECT pr.title, pr.state, pr.source_branch, pr.target_branch,
           pr.created_at,
           COUNT(prr.id) AS review_count
    FROM pull_requests pr
    JOIN pull_request_reviews prr ON prr.pull_request_id = pr.id
    WHERE pr.state = 'open'
      AND prr.state = 'CHANGES_REQUESTED'
    GROUP BY pr.id, pr.title, pr.state, pr.source_branch,
             pr.target_branch, pr.created_at
    ORDER BY pr.created_at DESC
    LIMIT 500
    """
    return fetch(conn, sql)


@register("w18", "Commit Ancestor Traversal")
def w18(conn, cfg):
    if not cfg.get("sample_revision_hash"):
        return []
    sql = """
    WITH RECURSIVE ancestors AS (
        SELECT c.id, c.revision_hash, c.author_date, 0 AS depth
        FROM commits c
        WHERE c.revision_hash = %s
          AND c.project_id    = %s
        UNION ALL
        SELECT parent.id, parent.revision_hash, parent.author_date, a.depth + 1
        FROM ancestors a
        JOIN commit_parents cp ON cp.commit_id = a.id
        JOIN commits parent    ON parent.id = cp.parent_commit_id
        WHERE a.depth < 50
    )
    SELECT revision_hash, author_date, depth
    FROM ancestors
    WHERE depth > 0
    ORDER BY depth
    """
    return fetch(conn, sql, (cfg["sample_revision_hash"], cfg["project_id"]))


@register("w19", "Cross-Entity Correlation - Commit <-> Issue")
def w19(conn, cfg):
    sql = """
    SELECT c.revision_hash AS commit_hash,
           c.author_date,
           i.title         AS issue_title,
           i.status        AS issue_status,
           i.created_at    AS issue_created_at
    FROM commit_issue_links cil
    JOIN commits c ON c.id = cil.commit_id
    JOIN issues  i ON i.id = cil.issue_id
    WHERE c.project_id = %s
    LIMIT 2000
    """
    return fetch(conn, sql, (cfg["project_id"],))


def _tsquery_or(terms: list[str]) -> str:
    """'a | b | c' for to_tsquery, keeping only alphanumeric characters."""
    cleaned = []
    for t in terms:
        c = re.sub(r"[^A-Za-z0-9]+", "", t)
        if c:
            cleaned.append(c)
    return " | ".join(cleaned)


# The WHERE expression must match idx_pull_requests_fts for the index to be used.
@register("w20", "PR Lifecycle Chain Analysis - Security Update PRs")
def w20(conn, cfg):
    tsquery = _tsquery_or(cfg["security_search_terms"])
    sql = """
    SELECT pr.title, pr.state, pr.created_at,
           MIN(prr.submitted_at)  AS first_review_at,
           MAX(prr.submitted_at)  AS last_review_at,
           COUNT(prr.id)          AS review_count,
           EXTRACT(EPOCH FROM (MIN(prr.submitted_at) - pr.created_at))/3600.0
               AS time_to_first_review_h
    FROM pull_requests pr
    LEFT JOIN pull_request_reviews prr ON prr.pull_request_id = pr.id
    WHERE to_tsvector('english', coalesce(pr.title, '') || ' ' || coalesce(pr.description, ''))
          @@ to_tsquery('english', %s)
    GROUP BY pr.id, pr.title, pr.state, pr.created_at
    ORDER BY pr.created_at DESC
    LIMIT 500
    """
    return fetch(conn, sql, (tsquery,))


@register("w21", "Pull Request First-Response Analysis")
def w21(conn, cfg):
    sql = """
    WITH responses AS (
        SELECT pull_request_id, created_at, author_id AS responder_id
        FROM pull_request_comments
        UNION ALL
        SELECT prr.pull_request_id, prrc.created_at, prrc.creator_id
        FROM pull_request_review_comments prrc
        JOIN pull_request_reviews prr ON prr.id = prrc.pull_request_review_id
    ),
    first_response AS (
        SELECT pull_request_id,
               MIN(created_at)                                       AS first_response_at,
               (array_agg(responder_id ORDER BY created_at))[1]     AS first_responder_id
        FROM responses
        GROUP BY pull_request_id
    )
    SELECT fr.pull_request_id,
           fr.first_response_at,
           fr.first_responder_id,
           EXTRACT(EPOCH FROM (fr.first_response_at - pr.created_at))/3600.0
               AS time_to_first_response_h
    FROM first_response fr
    JOIN pull_requests pr ON pr.id = fr.pull_request_id
    LIMIT 2000
    """
    return fetch(conn, sql)


@register("w24", "Pull Request Lifecycle Analysis")
def w24(conn, cfg):
    sql = """
    WITH review_stats AS (
        SELECT pull_request_id,
               MIN(submitted_at)                                          AS first_review_at,
               MIN(submitted_at) FILTER (WHERE state = 'APPROVED')       AS approved_at
        FROM pull_request_reviews
        GROUP BY pull_request_id
    )
    SELECT AVG(EXTRACT(EPOCH FROM (rs.first_review_at - pr.created_at))/3600.0)
               AS avg_time_to_first_review_h,
           AVG(EXTRACT(EPOCH FROM (rs.approved_at    - pr.created_at))/3600.0)
               AS avg_time_to_approval_h,
           COUNT(*) AS pr_count
    FROM pull_requests pr
    LEFT JOIN review_stats rs ON rs.pull_request_id = pr.id
    """
    return fetch(conn, sql)


@register("w25", "Repository Activity Status Transition")
def w25(conn, cfg):
    sql = """
    WITH activity AS (
        SELECT project_id, author_date AS ts FROM commits
        UNION ALL SELECT project_id, created_at FROM issues
        UNION ALL SELECT project_id, created_at FROM pull_requests
        UNION ALL
            SELECT i.project_id, ic.created_at
            FROM issue_comments ic
            JOIN issues i ON i.id = ic.issue_id
        UNION ALL
            SELECT pr.project_id, prc.created_at
            FROM pull_request_comments prc
            JOIN pull_requests pr ON pr.id = prc.pull_request_id
    ),
    monthly AS (
        SELECT project_id,
               EXTRACT(YEAR FROM ts)::int  AS year,
               EXTRACT(MONTH FROM ts)::int AS month,
               COUNT(*) AS activity_count
        FROM activity
        WHERE project_id IS NOT NULL
        GROUP BY project_id, year, month
    )
    SELECT project_id, year, month, activity_count,
           CASE WHEN activity_count >= 10 THEN 'active'
                WHEN activity_count >= 1  THEN 'inactive'
                ELSE 'dormant' END AS status
    FROM monthly
    ORDER BY project_id, year, month
    """
    return fetch(conn, sql)


@register("w26", "Cross-Entity Union Aggregation - Unified Activity Stream")
def w26(conn, cfg):
    sql = """
    WITH activity AS (
        SELECT project_id, author_date AS ts, 'commit'        AS type FROM commits
        UNION ALL SELECT project_id, created_at, 'issue'       FROM issues
        UNION ALL SELECT project_id, created_at, 'pr'          FROM pull_requests
        UNION ALL
            SELECT i.project_id, ic.created_at, 'issue_comment'
            FROM issue_comments ic
            JOIN issues i ON i.id = ic.issue_id
        UNION ALL
            SELECT pr.project_id, prc.created_at, 'pr_comment'
            FROM pull_request_comments prc
            JOIN pull_requests pr ON pr.id = prc.pull_request_id
    )
    SELECT project_id,
           EXTRACT(YEAR FROM ts)::int  AS year,
           EXTRACT(MONTH FROM ts)::int AS month,
           type,
           COUNT(*) AS count
    FROM activity
    WHERE project_id IS NOT NULL
    GROUP BY project_id, year, month, type
    ORDER BY project_id, year, month, type
    """
    return fetch(conn, sql)


@register("w27", "Large-Scale Commit-Author Join (author_id diversity proxy)")
def w27(conn, cfg):
    sql = """
    SELECT author_id, COUNT(*) AS commit_count
    FROM commits
    WHERE author_id IS NOT NULL
    GROUP BY author_id
    ORDER BY commit_count DESC
    """
    per_author = fetch(conn, sql)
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


# Participants are the distinct union of comment and event authors.
@register("w28", "Issue Full-Context Retrieval - Locked vs Non-locked")
def w28(conn, cfg):
    sql = """
    WITH issue_locked AS (
        SELECT issue_id,
               bool_or(status = 'locked') AS is_locked
        FROM events
        GROUP BY issue_id
    ),
    participants AS (
        SELECT issue_id, author_id FROM issue_comments WHERE author_id IS NOT NULL
        UNION
        SELECT issue_id, author_id FROM events         WHERE author_id IS NOT NULL
    ),
    participant_counts AS (
        SELECT issue_id, COUNT(DISTINCT author_id) AS participant_count
        FROM participants
        GROUP BY issue_id
    ),
    comment_counts AS (
        SELECT issue_id, COUNT(*) AS cnt FROM issue_comments GROUP BY issue_id
    )
    SELECT COALESCE(il.is_locked, FALSE) AS is_locked,
           AVG(COALESCE(cc.cnt, 0))              AS avg_comment_count,
           AVG(COALESCE(pc.participant_count, 0)) AS avg_participant_count,
           COUNT(*)                 AS issue_count
    FROM issues i
    LEFT JOIN issue_locked        il ON il.issue_id = i.id
    LEFT JOIN participant_counts  pc ON pc.issue_id = i.id
    LEFT JOIN comment_counts      cc ON cc.issue_id = i.id
    WHERE i.project_id = %s
    GROUP BY COALESCE(il.is_locked, FALSE)
    """
    return fetch(conn, sql, (cfg["project_id"],))


@register("w29", "Repository File-Path Query")
def w29(conn, cfg):
    prefixes = cfg["path_prefixes"]
    conditions = " OR ".join(["path LIKE %s"] * len(prefixes))
    params = tuple(p + "%" for p in prefixes)
    sql = f"""
    SELECT project_id,
           COUNT(*) AS matching_file_count,
           (array_agg(path ORDER BY path))[1:5] AS sample_paths
    FROM files
    WHERE {conditions}
    GROUP BY project_id
    ORDER BY matching_file_count DESC
    """
    return fetch(conn, sql, params)


@register("w31", "Multi-Event Contributor Aggregation - Top-N per Project")
def w31(conn, cfg):
    top_n = cfg["top_n"]
    sql = """
    WITH all_activity AS (
        SELECT project_id, author_id FROM commits
        UNION ALL
        SELECT i.project_id, ic.author_id
        FROM issue_comments ic
        JOIN issues i ON i.id = ic.issue_id
        WHERE ic.author_id IS NOT NULL
        UNION ALL
        SELECT pr.project_id, prc.author_id
        FROM pull_request_comments prc
        JOIN pull_requests pr ON pr.id = prc.pull_request_id
        WHERE prc.author_id IS NOT NULL
        UNION ALL
        SELECT pr.project_id, prrc.creator_id
        FROM pull_request_review_comments prrc
        JOIN pull_request_reviews prr ON prr.id = prrc.pull_request_review_id
        JOIN pull_requests pr         ON pr.id  = prr.pull_request_id
        WHERE prrc.creator_id IS NOT NULL
    ),
    ranked AS (
        SELECT project_id, author_id,
               COUNT(*) AS activity_count,
               ROW_NUMBER() OVER (PARTITION BY project_id ORDER BY COUNT(*) DESC) AS rn
        FROM all_activity
        WHERE author_id IS NOT NULL
        GROUP BY project_id, author_id
    )
    SELECT project_id, author_id, activity_count
    FROM ranked
    WHERE rn <= %s
    ORDER BY project_id, activity_count DESC
    """
    return fetch(conn, sql, (top_n,))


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


@register("w33", "Project Dependency PageRank (shared-contributor graph)")
def w33(conn, cfg):
    sql = """
    SELECT author_id, array_agg(DISTINCT project_id) AS projects
    FROM commits
    WHERE author_id IS NOT NULL
    GROUP BY author_id
    HAVING COUNT(DISTINCT project_id) > 1
    """
    rows = fetch(conn, sql)
    edges: Counter = Counter()
    nodes: set = set()
    for row in rows:
        proj_ids = sorted(str(p) for p in row["projects"])
        nodes.update(proj_ids)
        for a, b in itertools.combinations(proj_ids, 2):
            edges[(a, b)] += 1
    ranks = _power_iteration_pagerank(nodes, edges)
    return sorted(
        ({"project_id": p, "pagerank": r} for p, r in ranks.items()),
        key=lambda d: d["pagerank"], reverse=True
    )


@register("w34", "Core Contributor Identification - Top-5 per Project")
def w34(conn, cfg):
    sql = """
    WITH scored AS (
        SELECT c.project_id, c.author_id,
               COUNT(DISTINCT c.id)  AS commit_count,
               COUNT(fa.id)          AS files_modified,
               COUNT(DISTINCT c.id) + COUNT(fa.id) AS score,
               ROW_NUMBER() OVER (
                   PARTITION BY c.project_id
                   ORDER BY COUNT(DISTINCT c.id) + COUNT(fa.id) DESC
               ) AS rn
        FROM commits c
        LEFT JOIN file_actions fa ON fa.commit_id = c.id
        WHERE c.author_id IS NOT NULL
        GROUP BY c.project_id, c.author_id
    )
    SELECT project_id, author_id, commit_count, files_modified, score
    FROM scored
    WHERE rn <= 5
    ORDER BY project_id, score DESC
    """
    return fetch(conn, sql)


@register("w36", "Contribution Coverage Gap Analysis")
def w36(conn, cfg):
    sql = """
    WITH all_actors AS (
        SELECT project_id, author_id FROM commits WHERE author_id IS NOT NULL
        UNION
        SELECT i.project_id, ic.author_id
        FROM issue_comments ic
        JOIN issues i ON i.id = ic.issue_id
        WHERE ic.author_id IS NOT NULL
        UNION
        SELECT pr.project_id, prc.author_id
        FROM pull_request_comments prc
        JOIN pull_requests pr ON pr.id = prc.pull_request_id
        WHERE prc.author_id IS NOT NULL
        UNION
        SELECT pr.project_id, prrc.creator_id
        FROM pull_request_review_comments prrc
        JOIN pull_request_reviews prr ON prr.id = prrc.pull_request_review_id
        JOIN pull_requests pr         ON pr.id  = prr.pull_request_id
        WHERE prrc.creator_id IS NOT NULL
    ),
    commit_actors AS (
        SELECT DISTINCT project_id, author_id FROM commits WHERE author_id IS NOT NULL
    )
    SELECT aa.project_id,
           COUNT(DISTINCT aa.author_id)
               FILTER (WHERE ca.author_id IS NULL) AS gap_count,
           array_agg(DISTINCT aa.author_id)
               FILTER (WHERE ca.author_id IS NULL) AS non_committer_contributors
    FROM all_actors aa
    LEFT JOIN commit_actors ca
           ON ca.project_id = aa.project_id AND ca.author_id = aa.author_id
    GROUP BY aa.project_id
    ORDER BY gap_count DESC
    """
    return fetch(conn, sql)


@register("w37", "Cross-Repository Commit Overlap Detection (+ clone evidence)")
def w37(conn, cfg):
    sql = """
    WITH multi_project AS (
        SELECT revision_hash,
               array_agg(DISTINCT project_id) AS projects,
               COUNT(DISTINCT project_id)      AS project_count
        FROM commits
        WHERE project_id = ANY(%s)
        GROUP BY revision_hash
        HAVING COUNT(DISTINCT project_id) >= 2
    )
    SELECT mp.revision_hash,
           mp.projects,
           COALESCE(SUM(ccs.clone_count), 0) AS clone_evidence_count
    FROM multi_project mp
    LEFT JOIN commits c
           ON c.revision_hash = mp.revision_hash
    LEFT JOIN clone_commit_summary ccs
           ON ccs.commit_id = c.id
    GROUP BY mp.revision_hash, mp.projects
    ORDER BY clone_evidence_count DESC
    LIMIT 1000
    """
    return fetch(conn, sql, (cfg["all_sample_project_ids"],))


@register("w39", "First-Occurrence Detection - New Contributors After Event")
def w39(conn, cfg):
    sql = """
    SELECT author_id,
           MIN(author_date) AS first_commit_date
    FROM commits
    WHERE project_id = %s
      AND author_id IS NOT NULL
    GROUP BY author_id
    HAVING MIN(author_date) > %s
    ORDER BY first_commit_date
    """
    return fetch(conn, sql, (cfg["project_id"], cfg["project_event_date"]))


def main():
    parser = argparse.ArgumentParser(description="PostgreSQL workload latency benchmark")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=15432)
    parser.add_argument("--user", default="postgres")
    parser.add_argument("--password", default=os.environ.get("PG_PASSWORD"))
    parser.add_argument("--db", default="benchmark_pg_s")
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--workloads", default="",
                        help="comma-separated ids, e.g. w01,w07 (default: all)")
    parser.add_argument("--out", default="results",
                        help="output directory for the CSV files")
    args = parser.parse_args()

    if not args.password:
        raise SystemExit("No password given. Use --password or set PG_PASSWORD.")

    dsn = f"host={args.host} port={args.port} dbname={args.db} user={args.user} password={args.password}"
    print(f"Connecting to {args.host}:{args.port}/{args.db}")

    with psycopg.connect(dsn) as conn:
        conn.autocommit = True
        cfg = bootstrap_config(conn)
        print(f"  projects: {cfg['all_sample_project_ids'][:3]}{'...' if len(cfg['all_sample_project_ids']) > 3 else ''}"
              f"  (n={len(cfg['all_sample_project_ids'])})")
        print(f"  project_id: {cfg['project_id']}")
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
        rows = run_benchmark(selected, conn, cfg, args.warmup, args.runs)

    out_dir = Path(args.out)
    raw_path = out_dir / "pg_raw_results.csv"
    summary_path = out_dir / "pg_summary_results.csv"
    write_csv(rows, raw_path)
    write_summary_csv(rows, summary_path)
    print(f"\nWrote {raw_path} and {summary_path}")


if __name__ == "__main__":
    main()