#!/usr/bin/env python3
"""
Load a sampled tier of SmartSHARK (MongoDB, smartshark_2_2) into PostgreSQL.

Filtering, field sets, steps and timing phases match load_neo.py. Differences:

  - The constraints phase creates the tables (PK / UNIQUE / FK). There are no
    identity indexes, so that phase is always ~0 s.
  - Benchmark indexes also cover foreign key columns, which PostgreSQL does
    not index automatically.
  - Fulltext indexes are GIN indexes on to_tsvector('english', ...).
  - Commit parents are resolved within the same vcs_system, so equal hashes
    in different projects are not mixed up (Neo4j resolves them globally).
  - References to records outside the tier are set to NULL or dropped and
    counted in the log.
  - ANALYZE runs after loading and is timed separately. Compare the sum of the
    four phases with the other databases, not the total wall time.

Usage:
    export PG_PASSWORD='...'
    python load_pg.py [--tier M] [--batch-size 500] [--skip-hunks]
    python load_pg.py --only commits issues prs
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime

import psycopg
from psycopg.conninfo import make_conninfo
from bson import ObjectId
from pymongo import MongoClient
from pymongo.errors import ExecutionTimeout

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "smartshark_2_2"

PG_HOST = os.environ.get("PG_HOST", "localhost")
PG_PORT = os.environ.get("PG_PORT", "5432")
PG_USER = os.environ.get("PG_USER", "postgres")
SAMPLING_RECORD = "sampling_record.json"
TIER = "M"
BATCH_SIZE = 500
MSG_LIMIT = 1000    # truncate commit.message; 0 = no limit

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout),
              logging.FileHandler("etl_pg.log")]
)
log = logging.getLogger(__name__)


def get_pg_dsn(dbname):
    password = os.environ.get("PG_PASSWORD")
    if not password:
        raise SystemExit(
            "PG_PASSWORD is not set.\n"
            "  Linux/macOS:         export PG_PASSWORD='...'\n"
            "  Windows PowerShell:  $env:PG_PASSWORD = '...'"
        )
    return make_conninfo(host=PG_HOST, port=PG_PORT, dbname=dbname,
                         user=PG_USER, password=password)


def recreate_database(pg_db):
    """
    Drop and recreate the target database. Inserts use ON CONFLICT DO NOTHING,
    so rerunning on an old database would skip existing rows and distort the
    loading time and storage size.
    """
    password = os.environ.get("PG_PASSWORD")
    if not password:
        raise SystemExit("PG_PASSWORD is not set (needed to recreate the database). "
                         "Set it or use --no-fresh-db.")
    admin_dsn = make_conninfo(host=PG_HOST, port=PG_PORT, dbname="postgres",
                              user=PG_USER, password=password)
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = %s AND pid <> pg_backend_pid()", (pg_db,))
            cur.execute(f'DROP DATABASE IF EXISTS "{pg_db}"')
            cur.execute(f'CREATE DATABASE "{pg_db}"')
    log.info(f"Recreated database {pg_db}")


def oid(v):
    return str(v) if v is not None else None


def oid_list(lst):
    return [str(x) for x in lst] if lst else []


def dt(v):
    # datetimes are bound as TIMESTAMP; anything else is passed as a string
    # and fails loudly if PostgreSQL cannot parse it
    if v is None:
        return None
    if isinstance(v, datetime):
        return v
    return str(v)


def txt(v, limit=None):
    # PostgreSQL text cannot contain NUL characters
    if v is None:
        return None
    s = v if isinstance(v, str) else str(v)
    s = s.replace("\x00", "")
    return s[:limit] if limit else s


def batched(iterable, n):
    buf = []
    for item in iterable:
        buf.append(item)
        if len(buf) == n:
            yield buf
            buf = []
    if buf:
        yield buf


TABLES_DDL = [
    ("projects", """
        id VARCHAR(24) PRIMARY KEY,
        name TEXT NOT NULL UNIQUE,
        vcs_url TEXT,
        repo_type TEXT,
        vcs_last_updated TIMESTAMP"""),
    ("files", """
        id VARCHAR(24) PRIMARY KEY,
        project_id VARCHAR(24) NOT NULL REFERENCES projects(id),
        path TEXT,
        extension VARCHAR(255)"""),
    ("commits", """
        id VARCHAR(24) PRIMARY KEY,
        project_id VARCHAR(24) NOT NULL REFERENCES projects(id),
        revision_hash TEXT,
        message TEXT,
        author_id VARCHAR(24),
        committer_id VARCHAR(24),
        author_date TIMESTAMP,
        committer_date TIMESTAMP"""),
    ("commit_parents", """
        commit_id VARCHAR(24) NOT NULL REFERENCES commits(id),
        parent_hash TEXT NOT NULL,
        parent_commit_id VARCHAR(24) REFERENCES commits(id),
        PRIMARY KEY (commit_id, parent_hash)"""),
    ("branches", """
        id VARCHAR(24) PRIMARY KEY,
        project_id VARCHAR(24) NOT NULL REFERENCES projects(id),
        commit_id VARCHAR(24) REFERENCES commits(id),
        name TEXT"""),
    ("tags", """
        id VARCHAR(24) PRIMARY KEY,
        project_id VARCHAR(24) NOT NULL REFERENCES projects(id),
        commit_id VARCHAR(24) REFERENCES commits(id),
        name TEXT,
        date TIMESTAMP,
        tagger_id VARCHAR(24)"""),
    ("file_actions", """
        id VARCHAR(24) PRIMARY KEY,
        commit_id VARCHAR(24) NOT NULL REFERENCES commits(id),
        file_id VARCHAR(24) REFERENCES files(id),
        file_path TEXT,
        mode TEXT,
        lines_added INTEGER,
        lines_deleted INTEGER"""),
    ("hunks", """
        id VARCHAR(24) PRIMARY KEY,
        file_action_id VARCHAR(24) NOT NULL REFERENCES file_actions(id),
        content TEXT"""),
    ("clone_commit_summary", """
        commit_id VARCHAR(24) PRIMARY KEY REFERENCES commits(id),
        project_id VARCHAR(24) NOT NULL REFERENCES projects(id),
        clone_count INTEGER,
        distinct_class_count INTEGER"""),
    ("issues", """
        id VARCHAR(24) PRIMARY KEY,
        project_id VARCHAR(24) NOT NULL REFERENCES projects(id),
        title TEXT,
        "desc" TEXT,
        status TEXT,
        resolution TEXT,
        issue_type TEXT,
        created_at TIMESTAMP,
        updated_at TIMESTAMP,
        creator_id VARCHAR(24),
        reporter_id VARCHAR(24),
        assignee_id VARCHAR(24),
        external_id TEXT"""),
    ("events", """
        id VARCHAR(24) PRIMARY KEY,
        issue_id VARCHAR(24) NOT NULL REFERENCES issues(id),
        author_id VARCHAR(24),
        status TEXT,
        old_value TEXT,
        new_value TEXT,
        created_at TIMESTAMP"""),
    ("issue_comments", """
        id VARCHAR(24) PRIMARY KEY,
        issue_id VARCHAR(24) NOT NULL REFERENCES issues(id),
        author_id VARCHAR(24),
        created_at TIMESTAMP,
        comment TEXT"""),
    ("commit_issue_links", """
        commit_id VARCHAR(24) NOT NULL REFERENCES commits(id),
        issue_id VARCHAR(24) NOT NULL REFERENCES issues(id),
        PRIMARY KEY (commit_id, issue_id)"""),
    ("pull_requests", """
        id VARCHAR(24) PRIMARY KEY,
        project_id VARCHAR(24) NOT NULL REFERENCES projects(id),
        title TEXT,
        description TEXT,
        state TEXT,
        created_at TIMESTAMP,
        updated_at TIMESTAMP,
        creator_id VARCHAR(24),
        source_branch TEXT,
        target_branch TEXT,
        source_commit_sha TEXT,
        target_commit_sha TEXT,
        is_draft BOOLEAN,
        is_locked BOOLEAN,
        author_association TEXT,
        requested_reviewer_ids TEXT[],
        linked_user_ids TEXT[]"""),
    ("pull_request_reviews", """
        id VARCHAR(24) PRIMARY KEY,
        pull_request_id VARCHAR(24) NOT NULL REFERENCES pull_requests(id),
        creator_id VARCHAR(24),
        state TEXT,
        submitted_at TIMESTAMP,
        commit_sha TEXT,
        author_association TEXT"""),
    ("pull_request_comments", """
        id VARCHAR(24) PRIMARY KEY,
        pull_request_id VARCHAR(24) NOT NULL REFERENCES pull_requests(id),
        author_id VARCHAR(24),
        created_at TIMESTAMP,
        comment TEXT,
        author_association TEXT"""),
    # no FK on in_reply_to_id: the parent comment may be inserted later
    ("pull_request_review_comments", """
        id VARCHAR(24) PRIMARY KEY,
        pull_request_review_id VARCHAR(24) NOT NULL REFERENCES pull_request_reviews(id),
        creator_id VARCHAR(24),
        created_at TIMESTAMP,
        path TEXT,
        comment TEXT,
        author_association TEXT,
        in_reply_to_id VARCHAR(24)"""),
]

COLUMNS = {
    "projects": ["id", "name", "vcs_url", "repo_type", "vcs_last_updated"],
    "files": ["id", "project_id", "path", "extension"],
    "commits": ["id", "project_id", "revision_hash", "message",
                "author_id", "committer_id", "author_date", "committer_date"],
    "commit_parents": ["commit_id", "parent_hash", "parent_commit_id"],
    "branches": ["id", "project_id", "commit_id", "name"],
    "tags": ["id", "project_id", "commit_id", "name", "date", "tagger_id"],
    "file_actions": ["id", "commit_id", "file_id", "file_path", "mode",
                     "lines_added", "lines_deleted"],
    "hunks": ["id", "file_action_id", "content"],
    "clone_commit_summary": ["commit_id", "project_id", "clone_count",
                             "distinct_class_count"],
    "issues": ["id", "project_id", "title", "desc", "status", "resolution",
               "issue_type", "created_at", "updated_at", "creator_id",
               "reporter_id", "assignee_id", "external_id"],
    "events": ["id", "issue_id", "author_id", "status", "old_value",
               "new_value", "created_at"],
    "issue_comments": ["id", "issue_id", "author_id", "created_at", "comment"],
    "commit_issue_links": ["commit_id", "issue_id"],
    "pull_requests": ["id", "project_id", "title", "description", "state",
                      "created_at", "updated_at", "creator_id", "source_branch",
                      "target_branch", "source_commit_sha", "target_commit_sha",
                      "is_draft", "is_locked", "author_association",
                      "requested_reviewer_ids", "linked_user_ids"],
    "pull_request_reviews": ["id", "pull_request_id", "creator_id", "state",
                             "submitted_at", "commit_sha", "author_association"],
    "pull_request_comments": ["id", "pull_request_id", "author_id", "created_at",
                              "comment", "author_association"],
    "pull_request_review_comments": ["id", "pull_request_review_id", "creator_id",
                                     "created_at", "path", "comment",
                                     "author_association", "in_reply_to_id"],
}


def _make_insert(table, cols):
    q_cols = ", ".join(f'"{c}"' for c in cols)
    ph = ", ".join(["%s"] * len(cols))
    return f'INSERT INTO {table} ({q_cols}) VALUES ({ph}) ON CONFLICT DO NOTHING'


INSERT_SQL = {t: _make_insert(t, cols) for t, cols in COLUMNS.items()}

# Kept empty for symmetry with load_neo.py; PK + ON CONFLICT handle deduplication.
ETL_IDENTITY_INDEXES = []

SECONDARY_INDEXES = [
    ("branches", ["name"]), ("branches", ["project_id"]),
    ("tags", ["name"]), ("tags", ["project_id"]),

    # revision_hash is not unique here (see module docstring)
    ("commits", ["project_id"]),
    ("commits", ["revision_hash"]),
    ("commits", ["author_date"]),
    ("commits", ["committer_date"]),
    ("commits", ["author_id"]),
    ("commits", ["committer_id"]),

    ("files", ["path"]), ("files", ["extension"]), ("files", ["project_id"]),

    ("file_actions", ["commit_id"]),
    ("file_actions", ["file_id"]),
    ("file_actions", ["mode"]),

    ("issues", ["project_id"]),
    ("issues", ["created_at"]),
    ("issues", ["status"]),
    ("issues", ["issue_type"]),
    ("issues", ["creator_id"]),
    ("issues", ["assignee_id"]),
    ("issues", ["reporter_id"]),
    ("issues", ["project_id", "external_id"]),

    ("issue_comments", ["issue_id", "created_at"]),
    ("issue_comments", ["author_id"]),

    ("pull_requests", ["project_id"]),
    ("pull_requests", ["created_at"]),
    ("pull_requests", ["state"]),
    ("pull_requests", ["creator_id"]),

    ("pull_request_comments", ["pull_request_id", "created_at"]),
    ("pull_request_comments", ["author_id"]),

    ("pull_request_reviews", ["creator_id"]),
    ("pull_request_reviews", ["state"]),

    ("pull_request_review_comments", ["in_reply_to_id"]),
    ("pull_request_review_comments", ["creator_id"]),

    ("clone_commit_summary", ["project_id"]),
    ("clone_commit_summary", ["clone_count"]),

    # foreign key columns used for joins
    ("commit_parents", ["commit_id"]),
    ("commit_parents", ["parent_commit_id"]),
    ("hunks", ["file_action_id"]),
    ("events", ["issue_id"]),
    ("commit_issue_links", ["issue_id"]),
    ("pull_request_reviews", ["pull_request_id"]),
    ("pull_request_review_comments", ["pull_request_review_id"]),
]

# Queries must use the same expressions to hit these indexes.
FULLTEXT_INDEXES = [
    ("idx_commits_message_fts", "commits",
     "to_tsvector('english', coalesce(message, ''))"),
    ("idx_issues_fts", "issues",
     "to_tsvector('english', coalesce(title, '') || ' ' || coalesce(\"desc\", ''))"),
    ("idx_pull_requests_fts", "pull_requests",
     "to_tsvector('english', coalesce(title, '') || ' ' || coalesce(description, ''))"),
]


class PGLoader:
    def __init__(self, dsn):
        self.conn = psycopg.connect(dsn, autocommit=False)

    def close(self):
        self.conn.close()

    def run_batch(self, sql, rows):
        # one transaction per batch
        if not rows:
            return
        try:
            with self.conn.cursor() as cur:
                cur.executemany(sql, rows)
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise

    def run(self, sql, params=None, fetch=False):
        try:
            with self.conn.cursor() as cur:
                cur.execute(sql, params)
                out = cur.fetchall() if fetch else None
            self.conn.commit()
            return out
        except Exception:
            self.conn.rollback()
            raise


def setup_constraints(loader, create=True):
    log.info("Creating tables")
    if create:
        for name, body in TABLES_DDL:
            loader.run(f"CREATE TABLE IF NOT EXISTS {name} ({body})")
            log.info(f"  {name}")
    else:
        log.info("  --skip-schema: using existing tables")
    verify_schema_columns(loader)


def verify_schema_columns(loader):
    # Fail early if existing tables lack columns used by the inserts.
    rows = loader.run(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = current_schema()", fetch=True)
    have = {}
    for t, c in rows:
        have.setdefault(t, set()).add(c)
    problems = []
    for table, cols in COLUMNS.items():
        if table not in have:
            problems.append(f"  missing table: {table}")
            continue
        missing = [c for c in cols if c not in have[table]]
        if missing:
            problems.append(f"  {table} is missing columns: {missing}")
    if problems:
        raise SystemExit("Existing schema does not match:\n" + "\n".join(problems))


def setup_identity_indexes(loader):
    log.info("Identity indexes: not needed (PK + ON CONFLICT), skipped")


def _index_name(table, cols):
    return f"idx_{table}_{'_'.join(cols)}"


def setup_indexes(loader):
    """Create all benchmark indexes. Abort if any of them fails."""
    log.info("Creating indexes")
    failures = []
    for table, cols in SECONDARY_INDEXES:
        name = _index_name(table, cols)
        col_list = ", ".join(f'"{c}"' for c in cols)
        try:
            loader.run(f"CREATE INDEX IF NOT EXISTS {name} ON {table} ({col_list})")
        except Exception as e:
            log.error(f"  failed {name}: {e}")
            failures.append((name, str(e)))
        else:
            log.info(f"  {name}")

    log.info("Creating fulltext indexes")
    for name, table, expr in FULLTEXT_INDEXES:
        try:
            loader.run(f"CREATE INDEX IF NOT EXISTS {name} ON {table} USING GIN ({expr})")
            log.info(f"  {name}")
        except Exception as e:
            log.error(f"  failed {name}: {e}")
            failures.append((name, str(e)))

    if failures:
        detail = "\n".join(f"  {n}: {err}" for n, err in failures)
        raise SystemExit(f"{len(failures)} index(es) failed, aborting:\n{detail}")


def analyze_all(loader):
    # refresh planner statistics after the bulk load
    log.info("Running ANALYZE")
    loader.run("ANALYZE")


def load_context(mongo_db, tier):
    with open(SAMPLING_RECORD) as f:
        record = json.load(f)

    selected = record["tiers"][tier]["projects"]
    project_ids = [ObjectId(p["project_id"]) for p in selected]
    log.info(f"Tier {tier}: {len(project_ids)} projects")

    vcs_systems = list(mongo_db.vcs_system.find({"project_id": {"$in": project_ids}}))
    issue_syss = list(mongo_db.issue_system.find({"project_id": {"$in": project_ids}}))
    pr_syss = list(mongo_db.pull_request_system.find({"project_id": {"$in": project_ids}}))

    return dict(
        project_ids=project_ids,
        vcs_ids=[v["_id"] for v in vcs_systems],
        vcs_to_proj={v["_id"]: v["project_id"] for v in vcs_systems},
        vcs_by_proj={v["project_id"]: v for v in vcs_systems},
        issue_sys_ids=[s["_id"] for s in issue_syss],
        issue_to_proj={s["_id"]: s["project_id"] for s in issue_syss},
        pr_sys_ids=[s["_id"] for s in pr_syss],
        pr_to_proj={s["_id"]: s["project_id"] for s in pr_syss},
    )


def get_commit_index(mongo_db, ctx):
    """commit _id -> project id (str) for all commits of the tier (cached)."""
    idx = ctx.get("_commit_index")
    if idx is None:
        idx = {}
        for d in mongo_db.commit.find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                      {"_id": 1, "vcs_system_id": 1}):
            idx[d["_id"]] = oid(ctx["vcs_to_proj"].get(d.get("vcs_system_id")))
        ctx["_commit_index"] = idx
        log.info(f"  commit index: {len(idx):,}")
    return idx


def get_file_meta(mongo_db, ctx):
    """file _id -> path for all files of the tier (cached)."""
    meta = ctx.get("_file_meta")
    if meta is None:
        meta = {f["_id"]: (f.get("path") or "")
                for f in mongo_db.file.find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                            {"_id": 1, "path": 1})}
        ctx["_file_meta"] = meta
        log.info(f"  file index: {len(meta):,}")
    return meta


def get_issue_ids(mongo_db, ctx):
    """Issue _ids of the tier, used to filter commit-issue links (cached)."""
    ids = ctx.get("_issue_ids")
    if ids is None:
        ids = {d["_id"] for d in mongo_db.issue.find(
            {"issue_system_id": {"$in": ctx["issue_sys_ids"]}}, {"_id": 1})}
        ctx["_issue_ids"] = ids
        log.info(f"  issue index: {len(ids):,}")
    return ids


def load_projects(mongo_db, loader, ctx):
    log.info("Loading projects")
    rows = []
    for p in mongo_db.project.find({"_id": {"$in": ctx["project_ids"]}}, {"name": 1}):
        vcs = ctx["vcs_by_proj"].get(p["_id"], {})
        rows.append((
            oid(p["_id"]),
            txt(p.get("name", "")),
            txt(vcs.get("url")),
            txt(vcs.get("repository_type")),
            dt(vcs.get("last_updated")),
        ))
    for batch in batched(rows, BATCH_SIZE):
        loader.run_batch(INSERT_SQL["projects"], batch)
    log.info(f"  {len(rows):,} projects")


def load_commits(mongo_db, loader, ctx, commit_batch=200):
    log.info("Loading commits")
    vcs_to_proj = ctx["vcs_to_proj"]

    hash_to_id = {}    # (vcs_system_id, revision_hash) -> commit id
    parent_buf = []    # (child_id, parent_hash, vcs_system_id)
    count = 0

    for batch_docs in batched(
        mongo_db.commit.find(
            {"vcs_system_id": {"$in": ctx["vcs_ids"]}},
            {"revision_hash": 1, "author_date": 1, "committer_date": 1,
             "message": 1, "author_id": 1, "committer_id": 1,
             "vcs_system_id": 1, "parents": 1}
        ), commit_batch
    ):
        rows = []
        for d in batch_docs:
            vcs_id = d.get("vcs_system_id")
            cid = oid(d["_id"])
            rev_hash = d.get("revision_hash", "")
            hash_to_id[(vcs_id, rev_hash)] = cid
            rows.append((
                cid,
                oid(vcs_to_proj.get(vcs_id)),
                rev_hash,
                txt(d.get("message"), MSG_LIMIT or None),
                oid(d.get("author_id")),
                oid(d.get("committer_id")),
                dt(d.get("author_date")),
                dt(d.get("committer_date")),
            ))
            for ph in (d.get("parents") or []):
                parent_buf.append((cid, ph, vcs_id))

        loader.run_batch(INSERT_SQL["commits"], rows)
        count += len(rows)
        if count % 5000 == 0:
            log.info(f"  {count:,} commits")

    log.info(f"  {count:,} commits")

    # Parents are inserted after all commits exist. parent_commit_id is NULL
    # when the parent is not in the same repository within the tier; the hash
    # is kept either way.
    t0 = time.time()
    parent_rows = [(cid, ph, hash_to_id.get((vcs_id, ph)))
                   for cid, ph, vcs_id in parent_buf]
    external = sum(1 for r in parent_rows if r[2] is None)
    total = 0
    for batch in batched(parent_rows, 2000):
        loader.run_batch(INSERT_SQL["commit_parents"], batch)
        total += len(batch)
        if total % 20000 == 0:
            log.info(f"    commit_parents {total:,}/{len(parent_rows):,}, "
                     f"{time.time() - t0:.1f}s")
    log.info(f"  {total:,} commit_parents in {time.time() - t0:.1f}s "
             f"({external:,} with parent outside the tier)")


def load_refs(mongo_db, loader, ctx):
    log.info("Loading branches and tags")
    vcs_to_proj = ctx["vcs_to_proj"]
    commit_proj = get_commit_index(mongo_db, ctx)

    dangling = 0
    rows = []
    for d in mongo_db.branch.find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                  {"name": 1, "vcs_system_id": 1, "commit_id": 1}):
        cid = d.get("commit_id")
        if cid is not None and cid not in commit_proj:
            dangling += 1
        rows.append((
            oid(d["_id"]),
            oid(vcs_to_proj.get(d.get("vcs_system_id"))),
            oid(cid) if cid in commit_proj else None,
            txt(d.get("name", "")),
        ))
    for batch in batched(rows, BATCH_SIZE):
        loader.run_batch(INSERT_SQL["branches"], batch)
    log.info(f"  {len(rows):,} branches")

    rows = []
    for d in mongo_db.tag.find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                               {"name": 1, "vcs_system_id": 1, "commit_id": 1,
                                "date": 1, "tagger_id": 1}):
        cid = d.get("commit_id")
        if cid is not None and cid not in commit_proj:
            dangling += 1
        rows.append((
            oid(d["_id"]),
            oid(vcs_to_proj.get(d.get("vcs_system_id"))),
            oid(cid) if cid in commit_proj else None,
            txt(d.get("name", "")),
            dt(d.get("date")),
            oid(d.get("tagger_id")),
        ))
    for batch in batched(rows, BATCH_SIZE):
        loader.run_batch(INSERT_SQL["tags"], batch)
    log.info(f"  {len(rows):,} tags")
    if dangling:
        log.warning(f"  {dangling:,} branches/tags point to commits outside the tier, "
                    f"commit_id set to NULL")


def load_files(mongo_db, loader, ctx):
    log.info("Loading files")
    vcs_to_proj = ctx["vcs_to_proj"]

    total = 0
    buf = []
    for d in mongo_db.file.find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                {"path": 1, "vcs_system_id": 1}):
        path = d.get("path", "") or ""
        buf.append((
            oid(d["_id"]),
            oid(vcs_to_proj.get(d.get("vcs_system_id"))),
            txt(path),
            (path.rsplit(".", 1)[-1][:255] if "." in path else ""),
        ))
        if len(buf) >= BATCH_SIZE:
            loader.run_batch(INSERT_SQL["files"], buf)
            total += len(buf)
            buf = []
    if buf:
        loader.run_batch(INSERT_SQL["files"], buf)
        total += len(buf)
    log.info(f"  {total:,} files")


def load_file_actions(mongo_db, loader, ctx, skip_hunks=False,
                      fa_batch=100, hunk_batch=50, commit_chunk=50):
    """
    Works in chunks of commit_chunk commits: all file actions of a chunk are
    inserted first, then their hunks (hunks.file_action_id is a foreign key).
    """
    log.info("Loading file actions" + (" (without hunks)" if skip_hunks else ""))

    commit_ids = list(get_commit_index(mongo_db, ctx).keys())
    file_meta = get_file_meta(mongo_db, ctx)
    total_commits = len(commit_ids)
    log.info(f"  {total_commits:,} commits, commit_chunk={commit_chunk}, fa_batch={fa_batch}")

    fa_total = hunk_total = dangling_file = 0

    for i, chunk in enumerate(batched(commit_ids, commit_chunk)):
        fa_docs = list(mongo_db.file_action.find(
            {"commit_id": {"$in": chunk}},
            {"commit_id": 1, "file_id": 1, "mode": 1, "lines_added": 1, "lines_deleted": 1}
        ))

        fa_buf = []
        for d in fa_docs:
            fid = d.get("file_id")
            if fid is not None and fid in file_meta:
                file_id, path = oid(fid), file_meta[fid]
            else:
                file_id, path = None, ""
                if fid is not None:
                    dangling_file += 1
            fa_buf.append((
                oid(d["_id"]),
                oid(d.get("commit_id")),
                file_id,
                txt(path),
                txt(d.get("mode", "")),
                d.get("lines_added", 0) or 0,
                d.get("lines_deleted", 0) or 0,
            ))
            if len(fa_buf) >= fa_batch:
                loader.run_batch(INSERT_SQL["file_actions"], fa_buf)
                fa_total += len(fa_buf)
                fa_buf = []
        if fa_buf:
            loader.run_batch(INSERT_SQL["file_actions"], fa_buf)
            fa_total += len(fa_buf)

        if not skip_hunks:
            fa_ids = [d["_id"] for d in fa_docs]
            hk_buf = []
            for fa_id_chunk in batched(fa_ids, 5000):
                for h in mongo_db.hunk.find(
                    {"file_action_id": {"$in": fa_id_chunk}},
                    {"content": 1, "file_action_id": 1}
                ):
                    hk_buf.append((
                        oid(h["_id"]),
                        oid(h["file_action_id"]),
                        txt(h.get("content", "")),
                    ))
                    if len(hk_buf) >= hunk_batch:
                        loader.run_batch(INSERT_SQL["hunks"], hk_buf)
                        hunk_total += len(hk_buf)
                        hk_buf = []
            if hk_buf:
                loader.run_batch(INSERT_SQL["hunks"], hk_buf)
                hunk_total += len(hk_buf)

        if (i + 1) % max(1, 500 // commit_chunk) == 0:
            done = min((i + 1) * commit_chunk, total_commits)
            log.info(f"  {done:,}/{total_commits:,} commits, "
                     f"{fa_total:,} file actions, {hunk_total:,} hunks")

    log.info(f"  {fa_total:,} file actions, {hunk_total:,} hunks")
    if dangling_file:
        log.warning(f"  {dangling_file:,} file actions reference files outside the tier, "
                    f"file_id set to NULL")


def _aggregate_clone_chunk(mongo_db, chunk, agg_max_time_ms, min_chunk_size=1):
    """
    Count clone instances per commit. On timeout the chunk is split in half and
    retried. If a single commit still times out the run fails rather than
    silently skipping it.
    """
    pipeline = [
        {"$match": {"commit_id": {"$in": chunk}}},
        {"$group": {
            "_id": "$commit_id",
            "clone_count": {"$sum": 1},
            "distinct_classes": {"$addToSet": "$clone_class"},
        }},
    ]
    try:
        return list(mongo_db.clone_instance.aggregate(
            pipeline, allowDiskUse=True, maxTimeMS=agg_max_time_ms
        ))
    except ExecutionTimeout:
        if len(chunk) <= min_chunk_size:
            log.error(f"  aggregation for commit_id={chunk} timed out "
                      f"(maxTimeMS={agg_max_time_ms}), aborting")
            raise
        mid = len(chunk) // 2
        log.info(f"    timeout on {len(chunk)} commits, retrying as {mid} + {len(chunk) - mid}")
        left = _aggregate_clone_chunk(mongo_db, chunk[:mid], agg_max_time_ms, min_chunk_size)
        right = _aggregate_clone_chunk(mongo_db, chunk[mid:], agg_max_time_ms, min_chunk_size)
        return left + right


def load_clones(mongo_db, loader, ctx, agg_batch=5000, commit_chunk=5000,
                agg_max_time_ms=600000):
    """Load per-commit clone summaries only, not the individual clone instances."""
    if "clone_instance" not in mongo_db.list_collection_names():
        log.info("No clone_instance collection in source, skipping clones")
        return
    log.info("Loading clone summaries")

    commit_proj = get_commit_index(mongo_db, ctx)
    commit_ids = list(commit_proj.keys())
    n_chunks = (len(commit_ids) + commit_chunk - 1) // commit_chunk

    total = 0
    t_start = time.time()
    for chunk_idx, chunk in enumerate(batched(commit_ids, commit_chunk)):
        t_chunk_start = time.time()
        results = _aggregate_clone_chunk(mongo_db, chunk, agg_max_time_ms)

        buf = []
        for d in results:
            cid = d["_id"]
            buf.append((
                oid(cid),
                commit_proj.get(cid),
                d.get("clone_count", 0),
                len(d.get("distinct_classes") or []),
            ))
            if len(buf) >= agg_batch:
                loader.run_batch(INSERT_SQL["clone_commit_summary"], buf)
                total += len(buf)
                buf = []
        if buf:
            loader.run_batch(INSERT_SQL["clone_commit_summary"], buf)
            total += len(buf)

        log.info(f"  chunk {chunk_idx + 1}/{n_chunks} in {time.time() - t_chunk_start:.1f}s, "
                 f"{total:,} summaries so far")

    log.info(f"  {total:,} clone summaries in {time.time() - t_start:.1f}s")


def load_issues(mongo_db, loader, ctx):
    log.info("Loading issues")
    issue_to_proj = ctx["issue_to_proj"]

    issue_ids = []
    issue_total = 0
    for batch_docs in batched(
        mongo_db.issue.find({"issue_system_id": {"$in": ctx["issue_sys_ids"]}}),
        BATCH_SIZE
    ):
        rows = []
        for d in batch_docs:
            issue_ids.append(d["_id"])
            rows.append((
                oid(d["_id"]),
                oid(issue_to_proj.get(d.get("issue_system_id"))),
                txt(d.get("title", "")),
                txt(d.get("desc") or d.get("description")),
                txt(d.get("status", "")),
                txt(d.get("resolution")),
                txt(d.get("issue_type") or d.get("type")),
                dt(d.get("created_at")),
                dt(d.get("updated_at")),
                oid(d.get("creator_id")),
                oid(d.get("reporter_id")),
                oid(d.get("assignee_id")),
                txt(d.get("external_id") or d.get("issue_id") or ""),
            ))
        loader.run_batch(INSERT_SQL["issues"], rows)
        issue_total += len(rows)
    log.info(f"  {issue_total:,} issues")

    ic_total = ev_total = 0
    for chunk in batched(issue_ids, 500):
        rows = [(oid(c["_id"]), oid(c.get("issue_id")), oid(c.get("author_id")),
                 dt(c.get("created_at")), txt(c.get("comment") or c.get("body")))
                for c in mongo_db.issue_comment.find({"issue_id": {"$in": chunk}})]
        loader.run_batch(INSERT_SQL["issue_comments"], rows)
        ic_total += len(rows)

        rows = [(oid(e["_id"]), oid(e.get("issue_id")), oid(e.get("author_id")),
                 txt(e.get("status", "")), txt(e.get("old_value")), txt(e.get("new_value")),
                 dt(e.get("created_at")))
                for e in mongo_db.event.find({"issue_id": {"$in": chunk}})]
        loader.run_batch(INSERT_SQL["events"], rows)
        ev_total += len(rows)

    log.info(f"  {ic_total:,} issue comments, {ev_total:,} events")


def load_commit_issue_links(mongo_db, loader, ctx):
    # commit.linked_issue_ids holds issue._id values; links to issues outside
    # the tier are dropped and counted.
    log.info("Loading commit-issue links")
    valid_issues = get_issue_ids(mongo_db, ctx)

    rows = []
    total = 0
    dropped = 0
    for d in mongo_db.commit.find(
        {"vcs_system_id": {"$in": ctx["vcs_ids"]},
         "linked_issue_ids": {"$exists": True, "$ne": []}},
        {"linked_issue_ids": 1}
    ):
        cid = oid(d["_id"])
        for iid in (d.get("linked_issue_ids") or []):
            if iid not in valid_issues:
                dropped += 1
                continue
            rows.append((cid, oid(iid)))
            if len(rows) >= BATCH_SIZE:
                loader.run_batch(INSERT_SQL["commit_issue_links"], rows)
                total += len(rows)
                rows = []
    if rows:
        loader.run_batch(INSERT_SQL["commit_issue_links"], rows)
        total += len(rows)
    log.info(f"  {total:,} commit_issue_links")
    if dropped:
        log.warning(f"  {dropped:,} links to issues outside the tier removed")


def load_pull_requests(mongo_db, loader, ctx):
    log.info("Loading pull requests")
    pr_to_proj = ctx["pr_to_proj"]

    pr_ids = []
    pr_total = 0
    for batch_docs in batched(
        mongo_db.pull_request.find({"pull_request_system_id": {"$in": ctx["pr_sys_ids"]}}),
        BATCH_SIZE
    ):
        rows = []
        for d in batch_docs:
            pr_ids.append(d["_id"])
            head = d.get("head") or {}
            base = d.get("base") or {}
            rows.append((
                oid(d["_id"]),
                oid(pr_to_proj.get(d.get("pull_request_system_id"))),
                txt(d.get("title", "")),
                txt(d.get("description") or d.get("body")),
                txt(d.get("state", "")),
                dt(d.get("created_at")),
                dt(d.get("updated_at")),
                oid(d.get("creator_id")),
                txt(d.get("source_branch") or head.get("ref", "")),
                txt(d.get("target_branch") or base.get("ref", "")),
                txt(d.get("source_commit_sha") or head.get("sha", "")),
                txt(d.get("target_commit_sha") or base.get("sha", "")),
                bool(d.get("is_draft", False)),
                bool(d.get("is_locked", False)),
                txt(d.get("author_association", "")),
                oid_list(d.get("requested_reviewer_ids")),
                oid_list(d.get("linked_user_ids")),
            ))
        loader.run_batch(INSERT_SQL["pull_requests"], rows)
        pr_total += len(rows)
    log.info(f"  {pr_total:,} pull requests")

    prc_total = rev_total = rvc_total = reply_total = 0
    rvc_buf = []

    for chunk in batched(pr_ids, 500):
        prc_rows = [(oid(c["_id"]), oid(c.get("pull_request_id")), oid(c.get("author_id")),
                     dt(c.get("created_at")), txt(c.get("comment") or c.get("body")),
                     txt(c.get("author_association", "")))
                    for c in mongo_db.pull_request_comment.find(
                        {"pull_request_id": {"$in": chunk}})]
        loader.run_batch(INSERT_SQL["pull_request_comments"], prc_rows)
        prc_total += len(prc_rows)

        review_ids = []
        rev_rows = []
        for rv in mongo_db.pull_request_review.find({"pull_request_id": {"$in": chunk}}):
            review_ids.append(rv["_id"])
            rev_rows.append((
                oid(rv["_id"]),
                oid(rv.get("pull_request_id")),
                oid(rv.get("creator_id")),
                txt(rv.get("state", "")),
                dt(rv.get("submitted_at")),
                txt(rv.get("commit_sha", "")),
                txt(rv.get("author_association", "")),
            ))
        loader.run_batch(INSERT_SQL["pull_request_reviews"], rev_rows)
        rev_total += len(rev_rows)

        for rc in mongo_db.pull_request_review_comment.find(
            {"pull_request_review_id": {"$in": review_ids}}
        ):
            in_reply = oid(rc.get("in_reply_to_id"))
            if in_reply:
                reply_total += 1
            rvc_buf.append((
                oid(rc["_id"]),
                oid(rc.get("pull_request_review_id")),
                oid(rc.get("creator_id")),
                dt(rc.get("created_at")),
                txt(rc.get("path", "")),
                txt(rc.get("comment") or rc.get("body")),
                txt(rc.get("author_association", "")),
                in_reply,
            ))
            if len(rvc_buf) >= BATCH_SIZE:
                loader.run_batch(INSERT_SQL["pull_request_review_comments"], rvc_buf)
                rvc_total += len(rvc_buf)
                rvc_buf = []

    if rvc_buf:
        loader.run_batch(INSERT_SQL["pull_request_review_comments"], rvc_buf)
        rvc_total += len(rvc_buf)

    log.info(f"  {prc_total:,} PR comments, {rev_total:,} reviews, "
             f"{rvc_total:,} review comments ({reply_total:,} replies)")


# fixed order because of foreign keys
STEP_CHOICES = ["projects", "commits", "refs", "files", "fileactions",
                "clones", "issues", "links", "prs"]


def run_load_steps(mongo_db, loader, ctx, steps, skip_hunks):
    step_fns = {
        "projects": lambda: load_projects(mongo_db, loader, ctx),
        "commits": lambda: load_commits(mongo_db, loader, ctx),
        "refs": lambda: load_refs(mongo_db, loader, ctx),
        "files": lambda: load_files(mongo_db, loader, ctx),
        "fileactions": lambda: load_file_actions(mongo_db, loader, ctx, skip_hunks),
        "clones": lambda: load_clones(mongo_db, loader, ctx),
        "issues": lambda: load_issues(mongo_db, loader, ctx),
        "links": lambda: load_commit_issue_links(mongo_db, loader, ctx),
        "prs": lambda: load_pull_requests(mongo_db, loader, ctx),
    }

    per_step = {}
    t_phase_start = time.time()
    for name in STEP_CHOICES:
        if name not in steps:
            continue
        t0 = time.time()
        step_fns[name]()
        per_step[name] = time.time() - t0

    return time.time() - t_phase_start, per_step


def count_rows(loader):
    # exact counts; n_live_tup is only an estimate
    counts = {}
    for name, _ in TABLES_DDL:
        counts[name] = loader.run(f"SELECT count(*) FROM {name}", fetch=True)[0][0]
    return counts


def main():
    global BATCH_SIZE, MSG_LIMIT

    parser = argparse.ArgumentParser(description="Load SmartSHARK into PostgreSQL")
    parser.add_argument("--tier", default=TIER)
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    parser.add_argument("--skip-hunks", action="store_true")
    parser.add_argument("--only", nargs="+", choices=STEP_CHOICES)
    parser.add_argument("--index-timing", choices=["before", "after"], default="after",
                        help="create benchmark indexes before or after loading the data")
    parser.add_argument("--pg-db", default=None,
                        help="target database, default benchmark_pg_<tier>")
    parser.add_argument("--msg-limit", type=int, default=MSG_LIMIT,
                        help="truncate commit messages to this length (0 = no limit)")
    parser.add_argument("--skip-schema", action="store_true",
                        help="use existing tables (implies --no-fresh-db)")
    parser.add_argument("--no-fresh-db", action="store_true",
                        help="do not recreate the target database (debugging only)")
    parser.add_argument("--no-analyze", action="store_true",
                        help="skip ANALYZE after loading")
    args = parser.parse_args()

    BATCH_SIZE = args.batch_size
    MSG_LIMIT = args.msg_limit
    pg_db = args.pg_db or f"benchmark_pg_{args.tier.lower()}"

    log.info(f"MongoDB: {MONGO_URI}/{MONGO_DB}, PostgreSQL: {PG_HOST}:{PG_PORT}/{pg_db}, "
             f"tier: {args.tier}")

    if args.no_fresh_db or args.skip_schema:
        log.info("Using existing database "
                 f"({'--skip-schema' if args.skip_schema else '--no-fresh-db'})")
    else:
        recreate_database(pg_db)

    # socketTimeoutMS only guards against hanging reads; the clone aggregation
    # has its own maxTimeMS.
    mongo_db = MongoClient(
        MONGO_URI,
        connectTimeoutMS=10000,
        socketTimeoutMS=1800000,
        serverSelectionTimeoutMS=10000,
    )[MONGO_DB]
    loader = PGLoader(get_pg_dsn(pg_db))
    steps = args.only or STEP_CHOICES

    timings = {}
    t_total_start = time.time()

    t0 = time.time()
    setup_constraints(loader, create=not args.skip_schema)
    timings["constraints"] = time.time() - t0

    t0 = time.time()
    setup_identity_indexes(loader)
    timings["identity_indexes"] = time.time() - t0

    ctx = load_context(mongo_db, args.tier)

    if args.index_timing == "before":
        t0 = time.time()
        setup_indexes(loader)
        timings["indexes"] = time.time() - t0

        timings["load_data"], timings["load_data_by_step"] = run_load_steps(
            mongo_db, loader, ctx, steps, args.skip_hunks)
    else:
        timings["load_data"], timings["load_data_by_step"] = run_load_steps(
            mongo_db, loader, ctx, steps, args.skip_hunks)

        t0 = time.time()
        setup_indexes(loader)
        timings["indexes"] = time.time() - t0

    if args.no_analyze:
        timings["analyze"] = 0.0
    else:
        t0 = time.time()
        analyze_all(loader)
        timings["analyze"] = time.time() - t0

    timings["total"] = time.time() - t_total_start

    phase_sum = (timings["constraints"] + timings["identity_indexes"]
                 + timings["load_data"] + timings["indexes"])

    log.info("Timings:")
    log.info(f"  constraints       {timings['constraints']:.1f}s")
    log.info(f"  identity indexes  {timings['identity_indexes']:.1f}s")
    log.info(f"  load data         {timings['load_data']:.1f}s")
    for step_name, step_secs in timings["load_data_by_step"].items():
        log.info(f"    {step_name:<14s}  {step_secs:.1f}s")
    log.info(f"  indexes           {timings['indexes']:.1f}s")
    log.info(f"  sum of phases     {phase_sum:.1f}s")
    log.info(f"  analyze           {timings['analyze']:.1f}s (not in sum)")
    log.info(f"  total (wall)      {timings['total']:.1f}s")

    counts = count_rows(loader)
    timings["row_counts"] = counts
    log.info(f"{'table':<40} {'rows':>12}")
    for name, n in counts.items():
        log.info(f"  {name:<38} {n:>12,}")

    timings["phase_sum_comparable_with_neo4j"] = phase_sum

    with open("etl_timings_pg.json", "w") as f:
        json.dump(timings, f, indent=2, ensure_ascii=False)
    log.info("Timings written to etl_timings_pg.json")

    log.info(f"Done in {timings['total']:.1f}s")
    loader.close()
    mongo_db.client.close()


if __name__ == "__main__":
    main()