#!/usr/bin/env python3
"""
Load a sampled tier of SmartSHARK (MongoDB, smartshark_2_2) into Neo4j.

Projects are selected from sampling_record.json and filtered through their
vcs_system_id / issue_system_id / pull_request_system_id, as in load_mdb.py
and load_pg.py. Timings are written to etl_timings.json.

Usage:
    python load_neo.py [--tier S] [--batch-size 500] [--skip-hunks]
    python load_neo.py --only commits issues prs
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime

from bson import ObjectId
from pymongo import MongoClient
from pymongo.errors import ExecutionTimeout
from neo4j import GraphDatabase

MONGO_URI = "mongodb://localhost:27017"
MONGO_DB = "smartshark_2_2"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASS = os.environ.get("NEO4J_PASSWORD")
if not NEO4J_PASS:
    raise SystemExit(
        "NEO4J_PASSWORD is not set.\n"
        "  Linux/macOS:         export NEO4J_PASSWORD='...'\n"
        "  Windows PowerShell:  $env:NEO4J_PASSWORD = '...'"
    )

SAMPLING_RECORD = "sampling_record.json"
TIER = "M"
BATCH_SIZE = 500

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout),
              logging.FileHandler("etl_neo4j.log")]
)
log = logging.getLogger(__name__)


def oid(v):
    return str(v) if v is not None else None


def oid_list(lst):
    return [str(x) for x in lst] if lst else []


def dt(v):
    # Pass datetimes through unchanged so the driver stores them as Neo4j
    # temporal values (like BSON Date / PG TIMESTAMP), not as strings.
    if v is None:
        return None
    if isinstance(v, datetime):
        return v
    return str(v)


def batched(iterable, n):
    buf = []
    for item in iterable:
        buf.append(item)
        if len(buf) == n:
            yield buf
            buf = []
    if buf:
        yield buf


class Neo4jLoader:
    def __init__(self, uri, user, password):
        self.driver = GraphDatabase.driver(uri, auth=(user, password))

    def close(self):
        self.driver.close()

    def run_batch(self, cypher, rows):
        if not rows:
            return
        with self.driver.session() as s:
            s.run(cypher, rows=rows)

    def run(self, cypher, **params):
        with self.driver.session() as s:
            return s.run(cypher, **params)


CONSTRAINTS = [
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:Project)         REQUIRE n.name           IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:Commit)          REQUIRE n.revision_hash  IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:File)            REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:FileAction)      REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:Hunk)            REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:CloneSummary)    REQUIRE n.commit_id      IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:Issue)           REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:IssueComment)    REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:Event)           REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:PullRequest)     REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:PRComment)       REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:PRReview)        REQUIRE n._id            IS UNIQUE",
    "CREATE CONSTRAINT IF NOT EXISTS FOR (n:PRReviewComment) REQUIRE n._id            IS UNIQUE",
]

# Needed before loading so that MERGE on Branch/Tag (name, project_name) does
# not fall back to a label scan. Timed separately from the benchmark indexes.
# (Community Edition has no NODE KEY constraints.)
ETL_IDENTITY_INDEXES = [
    "CREATE INDEX IF NOT EXISTS FOR (n:Branch) ON (n.name, n.project_name)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Tag)    ON (n.name, n.project_name)",
]

# Indexes used by the benchmark queries, matching the MongoDB index set.
INDEXES = [
    "CREATE INDEX IF NOT EXISTS FOR (n:Branch) ON (n.name)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Branch) ON (n.project_name)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Tag)    ON (n.name)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Tag)    ON (n.project_name)",

    "CREATE INDEX IF NOT EXISTS FOR (n:Commit) ON (n.project_name)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Commit) ON (n.author_date)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Commit) ON (n.committer_date)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Commit) ON (n.author_id)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Commit) ON (n.committer_id)",

    "CREATE INDEX IF NOT EXISTS FOR (n:File) ON (n.path)",
    "CREATE INDEX IF NOT EXISTS FOR (n:File) ON (n.extension)",
    "CREATE INDEX IF NOT EXISTS FOR (n:File) ON (n.project_name)",

    "CREATE INDEX IF NOT EXISTS FOR (n:FileAction) ON (n.commit_id)",
    "CREATE INDEX IF NOT EXISTS FOR (n:FileAction) ON (n.file_id)",
    "CREATE INDEX IF NOT EXISTS FOR (n:FileAction) ON (n.mode)",

    "CREATE INDEX IF NOT EXISTS FOR (n:Issue) ON (n.project_name)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Issue) ON (n.created_at)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Issue) ON (n.status)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Issue) ON (n.issue_type)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Issue) ON (n.creator_id)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Issue) ON (n.assignee_id)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Issue) ON (n.reporter_id)",
    "CREATE INDEX IF NOT EXISTS FOR (n:Issue) ON (n.project_name, n.external_id)",

    "CREATE INDEX IF NOT EXISTS FOR (n:IssueComment) ON (n.created_at)",
    "CREATE INDEX IF NOT EXISTS FOR (n:IssueComment) ON (n.author_id)",

    "CREATE INDEX IF NOT EXISTS FOR (n:PullRequest) ON (n.project_name)",
    "CREATE INDEX IF NOT EXISTS FOR (n:PullRequest) ON (n.created_at)",
    "CREATE INDEX IF NOT EXISTS FOR (n:PullRequest) ON (n.state)",
    "CREATE INDEX IF NOT EXISTS FOR (n:PullRequest) ON (n.creator_id)",

    "CREATE INDEX IF NOT EXISTS FOR (n:PRComment) ON (n.created_at)",
    "CREATE INDEX IF NOT EXISTS FOR (n:PRComment) ON (n.author_id)",

    "CREATE INDEX IF NOT EXISTS FOR (n:PRReview) ON (n.creator_id)",
    "CREATE INDEX IF NOT EXISTS FOR (n:PRReview) ON (n.state)",

    "CREATE INDEX IF NOT EXISTS FOR (n:PRReviewComment) ON (n.in_reply_to_id)",
    "CREATE INDEX IF NOT EXISTS FOR (n:PRReviewComment) ON (n.creator_id)",

    "CREATE INDEX IF NOT EXISTS FOR (n:CloneSummary) ON (n.project_name)",
    "CREATE INDEX IF NOT EXISTS FOR (n:CloneSummary) ON (n.clone_count)",
]

FULLTEXT_INDEXES = [
    ("commitMessageFT", "Commit", ["message"]),
    ("issueFT", "Issue", ["title", "desc"]),
    ("pullRequestFT", "PullRequest", ["title", "description"]),
]


def setup_constraints(loader):
    log.info("Creating constraints")
    for c in CONSTRAINTS:
        try:
            loader.run(c)
        except Exception as e:
            log.warning(f"  skipped: {e.__class__.__name__}: {c[50:90]}")
        else:
            log.info(f"  {c.split('FOR')[1].strip()[:55]}")


def setup_identity_indexes(loader):
    log.info("Creating identity indexes")
    for idx in ETL_IDENTITY_INDEXES:
        try:
            loader.run(idx)
        except Exception as e:
            log.warning(f"  skipped: {e}")
        else:
            log.info(f"  {idx.split('ON')[1].strip()[:45]}")


def setup_indexes(loader):
    log.info("Creating indexes")
    for idx in INDEXES:
        try:
            loader.run(idx)
        except Exception as e:
            log.warning(f"  skipped: {e}")
        else:
            log.info(f"  {idx.split('ON')[1].strip()[:45]}")

    log.info("Creating fulltext indexes")
    for name, label, props in FULLTEXT_INDEXES:
        prop_list = ", ".join(f"n.{p}" for p in props)
        cypher = (f"CREATE FULLTEXT INDEX {name} IF NOT EXISTS "
                  f"FOR (n:{label}) ON EACH [{prop_list}]")
        try:
            loader.run(cypher)
            log.info(f"  {name}")
        except Exception as e:
            log.warning(f"  skipped: {e}")


def wait_for_index_online(loader, timeout=600):
    # Index creation is asynchronous in Neo4j. Wait until all indexes are
    # ONLINE so the measured time includes populating them.
    with loader.driver.session() as s:
        s.run(f"CALL db.awaitIndexes({timeout})")
    log.info("  all indexes online")


def load_context(mongo_db, tier):
    with open(SAMPLING_RECORD) as f:
        record = json.load(f)

    selected = record["tiers"][tier]["projects"]
    project_ids = [ObjectId(p["project_id"]) for p in selected]
    log.info(f"Tier {tier}: {len(project_ids)} projects")

    vcs_systems = list(mongo_db.vcs_system.find({"project_id": {"$in": project_ids}}))
    issue_syss = list(mongo_db.issue_system.find({"project_id": {"$in": project_ids}}))
    pr_syss = list(mongo_db.pull_request_system.find({"project_id": {"$in": project_ids}}))

    pid_to_name = {str(d["_id"]): d["name"]
                   for d in mongo_db.project.find({"_id": {"$in": project_ids}}, {"name": 1})}

    return dict(
        project_ids=project_ids,
        vcs_ids=[v["_id"] for v in vcs_systems],
        vcs_to_proj={v["_id"]: v["project_id"] for v in vcs_systems},
        issue_sys_ids=[s["_id"] for s in issue_syss],
        issue_to_proj={s["_id"]: s["project_id"] for s in issue_syss},
        pr_sys_ids=[s["_id"] for s in pr_syss],
        pr_to_proj={s["_id"]: s["project_id"] for s in pr_syss},
        pid_to_name=pid_to_name,
    )


def load_projects(mongo_db, loader, ctx):
    log.info("Loading projects")
    cypher = """
    UNWIND $rows AS r
    MERGE (p:Project {name: r.name})
    SET p._id = r._id
    """
    rows = [{"_id": oid(d["_id"]), "name": d["name"]}
            for d in mongo_db.project.find({"_id": {"$in": ctx["project_ids"]}}, {"name": 1})]
    for batch in batched(rows, BATCH_SIZE):
        loader.run_batch(cypher, batch)
    log.info(f"  {len(rows):,} projects")


def load_commits(mongo_db, loader, ctx):
    log.info("Loading commits")
    vcs_to_proj = ctx["vcs_to_proj"]
    pid_to_name = ctx["pid_to_name"]

    cypher_node = """
    UNWIND $rows AS r
    MERGE (c:Commit {revision_hash: r.revision_hash})
    SET c._id            = r._id,
        c.author_date    = r.author_date,
        c.committer_date = r.committer_date,
        c.message        = r.message,
        c.author_id      = r.author_id,
        c.committer_id   = r.committer_id,
        c.project_name   = r.project_name
    """
    cypher_belongs = """
    UNWIND $rows AS r
    MATCH (c:Commit {revision_hash: r.revision_hash})
    MATCH (p:Project {name: r.project_name})
    MERGE (c)-[:BELONGS_TO]->(p)
    """
    cypher_parent = """
    UNWIND $rows AS r
    MATCH (child:Commit  {revision_hash: r.child_hash})
    MATCH (parent:Commit {revision_hash: r.parent_hash})
    MERGE (parent)-[:PARENT_OF]->(child)
    """

    count = 0
    parent_buf = []
    belongs_buf = []

    for batch_docs in batched(
        mongo_db.commit.find(
            {"vcs_system_id": {"$in": ctx["vcs_ids"]}},
            {"revision_hash": 1, "author_date": 1, "committer_date": 1,
             "message": 1, "author_id": 1, "committer_id": 1,
             "vcs_system_id": 1, "parents": 1}
        ), 200
    ):
        node_rows = []
        for d in batch_docs:
            proj_id = vcs_to_proj.get(d.get("vcs_system_id"))
            rev_hash = d.get("revision_hash", "")
            proj_name = pid_to_name.get(oid(proj_id), "")
            msg = d.get("message", "") or ""
            node_rows.append({
                "_id": oid(d["_id"]),
                "revision_hash": rev_hash,
                "author_date": dt(d.get("author_date")),
                "committer_date": dt(d.get("committer_date")),
                "message": msg[:1000],
                "author_id": oid(d.get("author_id")),
                "committer_id": oid(d.get("committer_id")),
                "project_name": proj_name,
            })
            belongs_buf.append({"revision_hash": rev_hash, "project_name": proj_name})
            for ph in (d.get("parents") or []):
                parent_buf.append({"child_hash": rev_hash, "parent_hash": ph})

        loader.run_batch(cypher_node, node_rows)
        count += len(node_rows)

        if len(belongs_buf) >= 500:
            loader.run_batch(cypher_belongs, belongs_buf)
            belongs_buf = []

        if count % 5000 == 0:
            log.info(f"  {count:,} commits")

    if belongs_buf:
        loader.run_batch(cypher_belongs, belongs_buf)

    log.info(f"  {count:,} commits")

    # PARENT_OF edges are created only after all commit nodes exist. The source
    # cursor does not return parents before children, and a MATCH on a missing
    # node would drop the edge without any error.
    parent_total = 0
    t_parent_start = time.time()
    for batch in batched(parent_buf, 2000):
        loader.run_batch(cypher_parent, batch)
        parent_total += len(batch)
        if parent_total % 20000 == 0:
            log.info(f"    PARENT_OF {parent_total:,}/{len(parent_buf):,}, "
                     f"{time.time() - t_parent_start:.1f}s")

    log.info(f"  {parent_total:,} PARENT_OF edges in {time.time() - t_parent_start:.1f}s")


def load_refs(mongo_db, loader, ctx):
    log.info("Loading branches and tags")
    vcs_to_proj = ctx["vcs_to_proj"]
    pid_to_name = ctx["pid_to_name"]

    hash_cache = {}

    def get_hash(cid):
        if cid is None:
            return ""
        k = str(cid)
        if k not in hash_cache:
            doc = mongo_db.commit.find_one({"_id": cid}, {"revision_hash": 1})
            hash_cache[k] = doc.get("revision_hash", "") if doc else ""
        return hash_cache[k]

    cypher_branch = """
    UNWIND $rows AS r
    MERGE (b:Branch {name: r.name, project_name: r.project_name})
    WITH b, r
    MATCH (p:Project {name: r.project_name})
    MERGE (b)-[:BELONGS_TO]->(p)
    WITH b, r WHERE r.commit_hash <> ''
    MATCH (c:Commit {revision_hash: r.commit_hash})
    MERGE (b)-[:POINTS_TO]->(c)
    """
    rows = []
    for d in mongo_db.branch.find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                  {"name": 1, "vcs_system_id": 1, "commit_id": 1}):
        proj_id = vcs_to_proj.get(d.get("vcs_system_id"))
        rows.append({
            "name": d.get("name", ""),
            "project_name": pid_to_name.get(oid(proj_id), ""),
            "commit_hash": get_hash(d.get("commit_id")),
        })
    for batch in batched(rows, BATCH_SIZE):
        loader.run_batch(cypher_branch, batch)
    log.info(f"  {len(rows):,} branches")

    cypher_tag = """
    UNWIND $rows AS r
    MERGE (t:Tag {name: r.name, project_name: r.project_name})
    SET t.date = r.date, t.tagger_id = r.tagger_id
    WITH t, r
    MATCH (p:Project {name: r.project_name})
    MERGE (t)-[:BELONGS_TO]->(p)
    WITH t, r WHERE r.commit_hash <> ''
    MATCH (c:Commit {revision_hash: r.commit_hash})
    MERGE (t)-[:POINTS_TO]->(c)
    """
    rows = []
    for d in mongo_db.tag.find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                               {"name": 1, "vcs_system_id": 1, "commit_id": 1,
                                "date": 1, "tagger_id": 1}):
        proj_id = vcs_to_proj.get(d.get("vcs_system_id"))
        rows.append({
            "name": d.get("name", ""),
            "project_name": pid_to_name.get(oid(proj_id), ""),
            "date": dt(d.get("date")),
            "tagger_id": oid(d.get("tagger_id")),
            "commit_hash": get_hash(d.get("commit_id")),
        })
    for batch in batched(rows, BATCH_SIZE):
        loader.run_batch(cypher_tag, batch)
    log.info(f"  {len(rows):,} tags")


def load_files(mongo_db, loader, ctx):
    log.info("Loading files")
    vcs_to_proj = ctx["vcs_to_proj"]
    pid_to_name = ctx["pid_to_name"]

    cypher = """
    UNWIND $rows AS r
    MERGE (f:File {_id: r._id})
    SET f.path = r.path, f.extension = r.extension, f.project_name = r.project_name
    WITH f, r
    MATCH (p:Project {name: r.project_name})
    MERGE (f)-[:BELONGS_TO]->(p)
    """
    total = 0
    buf = []
    for d in mongo_db.file.find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                {"path": 1, "vcs_system_id": 1}):
        proj_id = vcs_to_proj.get(d.get("vcs_system_id"))
        path = d.get("path", "")
        buf.append({
            "_id": oid(d["_id"]),
            "path": path,
            "extension": path.rsplit(".", 1)[-1] if "." in path else "",
            "project_name": pid_to_name.get(oid(proj_id), ""),
        })
        if len(buf) >= BATCH_SIZE:
            loader.run_batch(cypher, buf)
            total += len(buf)
            buf = []
    if buf:
        loader.run_batch(cypher, buf)
        total += len(buf)
    log.info(f"  {total:,} files")


def load_file_actions(mongo_db, loader, ctx, skip_hunks=False,
                      fa_batch=100, hunk_batch=50, commit_chunk=50):
    """
    Works in chunks of commit_chunk commits. All file actions of a chunk are
    written first, then their hunks, so that the MATCH on FileAction in the
    hunk query always finds its node.
    """
    log.info("Loading file actions" + (" (without hunks)" if skip_hunks else ""))

    hash_map = {d["_id"]: d.get("revision_hash", "")
                for d in mongo_db.commit.find(
                    {"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                    {"_id": 1, "revision_hash": 1})}
    commit_ids = list(hash_map.keys())
    total_commits = len(commit_ids)
    log.info(f"  {total_commits:,} commits, commit_chunk={commit_chunk}, fa_batch={fa_batch}")

    cypher_fa = """
    UNWIND $rows AS r
    MERGE (fa:FileAction {_id: r._id})
    SET fa.mode = r.mode, fa.lines_added = r.lines_added,
        fa.lines_deleted = r.lines_deleted,
        fa.commit_id = r.commit_id, fa.file_id = r.file_id
    WITH fa, r WHERE r.commit_hash <> ''
    MATCH (c:Commit {revision_hash: r.commit_hash})
    MERGE (c)-[:MODIFIES]->(fa)
    WITH fa, r WHERE r.file_id <> ''
    MATCH (f:File {_id: r.file_id})
    MERGE (fa)-[:OF_FILE]->(f)
    """
    cypher_hunk = """
    UNWIND $rows AS r
    MERGE (h:Hunk {_id: r._id})
    SET h.content = r.content
    WITH h, r
    MATCH (fa:FileAction {_id: r.fa_id})
    MERGE (fa)-[:HAS_HUNK]->(h)
    """

    fa_total = hunk_total = 0

    for i, chunk in enumerate(batched(commit_ids, commit_chunk)):
        fa_docs = list(mongo_db.file_action.find(
            {"commit_id": {"$in": chunk}},
            {"commit_id": 1, "file_id": 1, "mode": 1, "lines_added": 1, "lines_deleted": 1}
        ))

        fa_buf = []
        for d in fa_docs:
            cid = d.get("commit_id")
            fid = d.get("file_id")
            fa_buf.append({
                "_id": oid(d["_id"]),
                "mode": d.get("mode", ""),
                "lines_added": d.get("lines_added", 0) or 0,
                "lines_deleted": d.get("lines_deleted", 0) or 0,
                "commit_id": oid(cid),
                "commit_hash": hash_map.get(cid, ""),
                "file_id": oid(fid) if fid else "",
            })
            if len(fa_buf) >= fa_batch:
                loader.run_batch(cypher_fa, fa_buf)
                fa_total += len(fa_buf)
                fa_buf = []
        if fa_buf:
            loader.run_batch(cypher_fa, fa_buf)
            fa_total += len(fa_buf)

        if not skip_hunks:
            fa_ids = [d["_id"] for d in fa_docs]
            hk_buf = []
            for fa_id_chunk in batched(fa_ids, 5000):
                for h in mongo_db.hunk.find(
                    {"file_action_id": {"$in": fa_id_chunk}},
                    {"content": 1, "file_action_id": 1}
                ):
                    hk_buf.append({
                        "_id": oid(h["_id"]),
                        "content": h.get("content", ""),
                        "fa_id": oid(h["file_action_id"]),
                    })
                    if len(hk_buf) >= hunk_batch:
                        loader.run_batch(cypher_hunk, hk_buf)
                        hunk_total += len(hk_buf)
                        hk_buf = []
            if hk_buf:
                loader.run_batch(cypher_hunk, hk_buf)
                hunk_total += len(hk_buf)

        if (i + 1) % max(1, 500 // commit_chunk) == 0:
            done = min((i + 1) * commit_chunk, total_commits)
            log.info(f"  {done:,}/{total_commits:,} commits, "
                     f"{fa_total:,} file actions, {hunk_total:,} hunks")

    log.info(f"  {fa_total:,} file actions, {hunk_total:,} hunks")


def _aggregate_clone_chunk(mongo_db, chunk, agg_max_time_ms, min_chunk_size=1):
    """
    Count clone instances per commit. clone_instance is heavily skewed, so on
    timeout the chunk is split in half and retried. If a single commit still
    times out the run fails rather than silently skipping it.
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
    """
    Load one CloneSummary node per commit (clone_count, distinct_class_count)
    instead of every clone instance. The instances stay in MongoDB.

    The aggregation runs per chunk of commits with maxTimeMS, because $group
    returns nothing until it has processed all matching documents.
    """
    if "clone_instance" not in mongo_db.list_collection_names():
        log.info("No clone_instance collection in source, skipping clones")
        return
    log.info("Loading clone summaries")

    vcs_to_proj = ctx["vcs_to_proj"]
    pid_to_name = ctx["pid_to_name"]

    # commit_id -> (revision_hash, project_name)
    hash_map = {}
    for d in mongo_db.commit.find(
        {"vcs_system_id": {"$in": ctx["vcs_ids"]}},
        {"_id": 1, "revision_hash": 1, "vcs_system_id": 1}
    ):
        proj_id = vcs_to_proj.get(d.get("vcs_system_id"))
        hash_map[d["_id"]] = (d.get("revision_hash", ""), pid_to_name.get(oid(proj_id), ""))

    commit_ids = list(hash_map.keys())
    n_chunks = (len(commit_ids) + commit_chunk - 1) // commit_chunk

    cypher = """
    UNWIND $rows AS r
    MERGE (cs:CloneSummary {commit_id: r.commit_id})
    SET cs.clone_count = r.clone_count,
        cs.distinct_class_count = r.distinct_class_count,
        cs.project_name = r.project_name
    WITH cs, r WHERE r.commit_hash <> ''
    MATCH (c:Commit {revision_hash: r.commit_hash})
    MERGE (c)-[:HAS_CLONE_SUMMARY]->(cs)
    """

    total = 0
    t_start = time.time()
    for chunk_idx, chunk in enumerate(batched(commit_ids, commit_chunk)):
        t_chunk_start = time.time()
        results = _aggregate_clone_chunk(mongo_db, chunk, agg_max_time_ms)

        buf = []
        for d in results:
            cid = d["_id"]
            rev_hash, proj_name = hash_map.get(cid, ("", ""))
            buf.append({
                "commit_id": oid(cid),
                "commit_hash": rev_hash,
                "project_name": proj_name,
                "clone_count": d.get("clone_count", 0),
                "distinct_class_count": len(d.get("distinct_classes") or []),
            })
            if len(buf) >= agg_batch:
                loader.run_batch(cypher, buf)
                total += len(buf)
                buf = []
        if buf:
            loader.run_batch(cypher, buf)
            total += len(buf)

        log.info(f"  chunk {chunk_idx + 1}/{n_chunks} in {time.time() - t_chunk_start:.1f}s, "
                 f"{total:,} summaries so far")

    log.info(f"  {total:,} clone summaries in {time.time() - t_start:.1f}s")


def load_issues(mongo_db, loader, ctx):
    log.info("Loading issues")
    issue_to_proj = ctx["issue_to_proj"]
    pid_to_name = ctx["pid_to_name"]

    cypher_issue = """
    UNWIND $rows AS r
    MERGE (i:Issue {_id: r._id})
    SET i.title = r.title, i.desc = r.desc, i.status = r.status,
        i.resolution = r.resolution, i.issue_type = r.issue_type,
        i.created_at = r.created_at, i.updated_at = r.updated_at,
        i.creator_id = r.creator_id, i.assignee_id = r.assignee_id,
        i.reporter_id = r.reporter_id, i.external_id = r.external_id,
        i.project_name = r.project_name
    WITH i, r
    MATCH (p:Project {name: r.project_name})
    MERGE (i)-[:BELONGS_TO]->(p)
    """
    cypher_comment = """
    UNWIND $rows AS r
    MERGE (ic:IssueComment {_id: r._id})
    SET ic.created_at = r.created_at, ic.author_id = r.author_id, ic.comment = r.comment
    WITH ic, r
    MATCH (i:Issue {_id: r.issue_id})
    MERGE (i)-[:HAS_COMMENT]->(ic)
    """
    cypher_event = """
    UNWIND $rows AS r
    MERGE (e:Event {_id: r._id})
    SET e.status = r.status, e.old_value = r.old_value, e.new_value = r.new_value,
        e.created_at = r.created_at, e.author_id = r.author_id
    WITH e, r
    MATCH (i:Issue {_id: r.issue_id})
    MERGE (i)-[:HAS_EVENT]->(e)
    """

    issue_ids = []
    issue_total = 0
    for batch_docs in batched(
        mongo_db.issue.find({"issue_system_id": {"$in": ctx["issue_sys_ids"]}}),
        BATCH_SIZE
    ):
        rows = []
        for d in batch_docs:
            proj_id = issue_to_proj.get(d.get("issue_system_id"))
            issue_ids.append(d["_id"])
            rows.append({
                "_id": oid(d["_id"]),
                "title": d.get("title", ""),
                "desc": d.get("desc", "") or d.get("description", ""),
                "status": d.get("status", ""),
                "resolution": d.get("resolution", ""),
                "issue_type": d.get("issue_type", "") or d.get("type", ""),
                "created_at": dt(d.get("created_at")),
                "updated_at": dt(d.get("updated_at")),
                "creator_id": oid(d.get("creator_id")),
                "assignee_id": oid(d.get("assignee_id")),
                "reporter_id": oid(d.get("reporter_id")),
                "external_id": str(d.get("external_id", "") or d.get("issue_id", "") or ""),
                "project_name": pid_to_name.get(oid(proj_id), ""),
            })
        loader.run_batch(cypher_issue, rows)
        issue_total += len(rows)
    log.info(f"  {issue_total:,} issues")

    ic_total = ev_total = 0
    for chunk in batched(issue_ids, 500):
        rows = [{"_id": oid(c["_id"]), "created_at": dt(c.get("created_at")),
                 "author_id": oid(c.get("author_id")),
                 "comment": c.get("comment", "") or c.get("body", ""),
                 "issue_id": oid(c.get("issue_id"))}
                for c in mongo_db.issue_comment.find({"issue_id": {"$in": chunk}})]
        loader.run_batch(cypher_comment, rows)
        ic_total += len(rows)

        rows = [{"_id": oid(e["_id"]),
                 "status": e.get("status", ""),
                 "old_value": str(e.get("old_value", "") or ""),
                 "new_value": str(e.get("new_value", "") or ""),
                 "created_at": dt(e.get("created_at")),
                 "author_id": oid(e.get("author_id")),
                 "issue_id": oid(e.get("issue_id"))}
                for e in mongo_db.event.find({"issue_id": {"$in": chunk}})]
        loader.run_batch(cypher_event, rows)
        ev_total += len(rows)

    log.info(f"  {ic_total:,} issue comments, {ev_total:,} events")


def load_commit_issue_links(mongo_db, loader, ctx):
    # commit.linked_issue_ids holds issue._id values (globally unique ObjectIds),
    # so the issue is matched by _id directly.
    log.info("Loading commit-issue links")

    cypher = """
    UNWIND $rows AS r
    MATCH (c:Commit {revision_hash: r.commit_hash})
    MATCH (i:Issue {_id: r.issue_id})
    MERGE (c)-[:LINKED_TO]->(i)
    """
    rows = []
    total = 0
    for d in mongo_db.commit.find(
        {"vcs_system_id": {"$in": ctx["vcs_ids"]},
         "linked_issue_ids": {"$exists": True, "$ne": []}},
        {"revision_hash": 1, "linked_issue_ids": 1}
    ):
        for iid in (d.get("linked_issue_ids") or []):
            rows.append({
                "commit_hash": d.get("revision_hash", ""),
                "issue_id": oid(iid),
            })
            if len(rows) >= BATCH_SIZE:
                loader.run_batch(cypher, rows)
                total += len(rows)
                rows = []
    if rows:
        loader.run_batch(cypher, rows)
        total += len(rows)
    log.info(f"  {total:,} LINKED_TO edges")


def load_pull_requests(mongo_db, loader, ctx):
    log.info("Loading pull requests")
    pr_to_proj = ctx["pr_to_proj"]
    pid_to_name = ctx["pid_to_name"]

    cypher_pr = """
    UNWIND $rows AS r
    MERGE (pr:PullRequest {_id: r._id})
    SET pr.title = r.title, pr.description = r.description, pr.state = r.state,
        pr.created_at = r.created_at, pr.updated_at = r.updated_at,
        pr.source_branch = r.source_branch, pr.target_branch = r.target_branch,
        pr.source_commit_sha = r.source_commit_sha, pr.target_commit_sha = r.target_commit_sha,
        pr.creator_id = r.creator_id, pr.is_draft = r.is_draft, pr.is_locked = r.is_locked,
        pr.author_association = r.author_association,
        pr.requested_reviewer_ids = r.requested_reviewer_ids,
        pr.linked_user_ids = r.linked_user_ids, pr.project_name = r.project_name
    WITH pr, r
    MATCH (p:Project {name: r.project_name})
    MERGE (pr)-[:BELONGS_TO]->(p)
    """
    cypher_prc = """
    UNWIND $rows AS r
    MERGE (prc:PRComment {_id: r._id})
    SET prc.created_at = r.created_at, prc.author_id = r.author_id,
        prc.author_association = r.author_association, prc.comment = r.comment
    WITH prc, r
    MATCH (pr:PullRequest {_id: r.pr_id})
    MERGE (pr)-[:HAS_COMMENT]->(prc)
    """
    cypher_rev = """
    UNWIND $rows AS r
    MERGE (rv:PRReview {_id: r._id})
    SET rv.state = r.state, rv.submitted_at = r.submitted_at,
        rv.author_association = r.author_association,
        rv.creator_id = r.creator_id, rv.commit_sha = r.commit_sha
    WITH rv, r
    MATCH (pr:PullRequest {_id: r.pr_id})
    MERGE (pr)-[:HAS_REVIEW]->(rv)
    """
    cypher_rvc = """
    UNWIND $rows AS r
    MERGE (rvc:PRReviewComment {_id: r._id})
    SET rvc.created_at = r.created_at, rvc.author_association = r.author_association,
        rvc.creator_id = r.creator_id, rvc.path = r.path,
        rvc.comment = r.comment, rvc.in_reply_to_id = r.in_reply_to_id
    WITH rvc, r
    MATCH (rv:PRReview {_id: r.review_id})
    MERGE (rv)-[:HAS_REVIEW_COMMENT]->(rvc)
    """
    cypher_reply = """
    UNWIND $rows AS r
    MATCH (child:PRReviewComment  {_id: r.child_id})
    MATCH (parent:PRReviewComment {_id: r.parent_id})
    MERGE (child)-[:IN_REPLY_TO]->(parent)
    """

    pr_ids = []
    pr_total = 0
    for batch_docs in batched(
        mongo_db.pull_request.find({"pull_request_system_id": {"$in": ctx["pr_sys_ids"]}}),
        BATCH_SIZE
    ):
        rows = []
        for d in batch_docs:
            pr_ids.append(d["_id"])
            proj_id = pr_to_proj.get(d.get("pull_request_system_id"))
            rows.append({
                "_id": oid(d["_id"]),
                "title": d.get("title", ""),
                "description": d.get("description", "") or d.get("body", ""),
                "state": d.get("state", ""),
                "created_at": dt(d.get("created_at")),
                "updated_at": dt(d.get("updated_at")),
                "source_branch": d.get("source_branch", "") or d.get("head", {}).get("ref", ""),
                "target_branch": d.get("target_branch", "") or d.get("base", {}).get("ref", ""),
                "source_commit_sha": d.get("source_commit_sha", "") or d.get("head", {}).get("sha", ""),
                "target_commit_sha": d.get("target_commit_sha", "") or d.get("base", {}).get("sha", ""),
                "creator_id": oid(d.get("creator_id")),
                "is_draft": bool(d.get("is_draft", False)),
                "is_locked": bool(d.get("is_locked", False)),
                "author_association": d.get("author_association", ""),
                "requested_reviewer_ids": oid_list(d.get("requested_reviewer_ids")),
                "linked_user_ids": oid_list(d.get("linked_user_ids")),
                "project_name": pid_to_name.get(oid(proj_id), ""),
            })
        loader.run_batch(cypher_pr, rows)
        pr_total += len(rows)
    log.info(f"  {pr_total:,} pull requests")

    prc_total = rev_total = rvc_total = reply_total = 0
    rvc_buf = []
    reply_buf = []

    for chunk in batched(pr_ids, 500):
        prc_rows = [{"_id": oid(c["_id"]), "created_at": dt(c.get("created_at")),
                     "author_id": oid(c.get("author_id")),
                     "author_association": c.get("author_association", ""),
                     "comment": c.get("comment", "") or c.get("body", ""),
                     "pr_id": oid(c.get("pull_request_id"))}
                    for c in mongo_db.pull_request_comment.find(
                        {"pull_request_id": {"$in": chunk}})]
        loader.run_batch(cypher_prc, prc_rows)
        prc_total += len(prc_rows)

        review_ids = []
        rev_rows = []
        for rv in mongo_db.pull_request_review.find({"pull_request_id": {"$in": chunk}}):
            review_ids.append(rv["_id"])
            rev_rows.append({
                "_id": oid(rv["_id"]),
                "state": rv.get("state", ""),
                "submitted_at": dt(rv.get("submitted_at")),
                "author_association": rv.get("author_association", ""),
                "creator_id": oid(rv.get("creator_id")),
                "commit_sha": rv.get("commit_sha", ""),
                "pr_id": oid(rv.get("pull_request_id")),
            })
        loader.run_batch(cypher_rev, rev_rows)
        rev_total += len(rev_rows)

        for rc in mongo_db.pull_request_review_comment.find(
            {"pull_request_review_id": {"$in": review_ids}}
        ):
            rc_id = oid(rc["_id"])
            in_reply = oid(rc.get("in_reply_to_id"))
            rvc_buf.append({
                "_id": rc_id,
                "created_at": dt(rc.get("created_at")),
                "author_association": rc.get("author_association", ""),
                "creator_id": oid(rc.get("creator_id")),
                "path": rc.get("path", ""),
                "comment": rc.get("comment", "") or rc.get("body", ""),
                "in_reply_to_id": in_reply,
                "review_id": oid(rc.get("pull_request_review_id")),
            })
            if in_reply:
                reply_buf.append({"child_id": rc_id, "parent_id": in_reply})
            if len(rvc_buf) >= BATCH_SIZE:
                loader.run_batch(cypher_rvc, rvc_buf)
                rvc_total += len(rvc_buf)
                rvc_buf = []

    if rvc_buf:
        loader.run_batch(cypher_rvc, rvc_buf)
        rvc_total += len(rvc_buf)

    # reply edges last, when all review comments exist
    for batch in batched(reply_buf, BATCH_SIZE):
        loader.run_batch(cypher_reply, batch)
        reply_total += len(batch)

    log.info(f"  {prc_total:,} PR comments, {rev_total:,} reviews, "
             f"{rvc_total:,} review comments, {reply_total:,} IN_REPLY_TO edges")


# fixed order, later steps depend on nodes created by earlier ones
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


def main():
    global BATCH_SIZE

    parser = argparse.ArgumentParser(description="Load SmartSHARK into Neo4j")
    parser.add_argument("--tier", default=TIER)
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    parser.add_argument("--skip-hunks", action="store_true")
    parser.add_argument("--only", nargs="+", choices=STEP_CHOICES)
    parser.add_argument("--index-timing", choices=["before", "after"], default="after",
                        help="create benchmark indexes before or after loading the data")
    args = parser.parse_args()

    BATCH_SIZE = args.batch_size

    log.info(f"MongoDB: {MONGO_URI}/{MONGO_DB}, Neo4j: {NEO4J_URI}, tier: {args.tier}")

    # socketTimeoutMS only guards against hanging reads; the clone aggregation
    # has its own maxTimeMS.
    mongo_db = MongoClient(
        MONGO_URI,
        connectTimeoutMS=10000,
        socketTimeoutMS=1800000,
        serverSelectionTimeoutMS=10000,
    )[MONGO_DB]
    loader = Neo4jLoader(NEO4J_URI, NEO4J_USER, NEO4J_PASS)
    steps = args.only or STEP_CHOICES

    timings = {}
    t_total_start = time.time()

    t0 = time.time()
    setup_constraints(loader)
    wait_for_index_online(loader)
    timings["constraints"] = time.time() - t0

    t0 = time.time()
    setup_identity_indexes(loader)
    wait_for_index_online(loader)
    timings["identity_indexes"] = time.time() - t0

    ctx = load_context(mongo_db, args.tier)

    if args.index_timing == "before":
        t0 = time.time()
        setup_indexes(loader)
        wait_for_index_online(loader)
        timings["indexes"] = time.time() - t0

        timings["load_data"], timings["load_data_by_step"] = run_load_steps(
            mongo_db, loader, ctx, steps, args.skip_hunks)
    else:
        timings["load_data"], timings["load_data_by_step"] = run_load_steps(
            mongo_db, loader, ctx, steps, args.skip_hunks)

        t0 = time.time()
        setup_indexes(loader)
        wait_for_index_online(loader)
        timings["indexes"] = time.time() - t0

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
    log.info(f"  total (wall)      {timings['total']:.1f}s")

    with open("etl_timings.json", "w") as f:
        json.dump(timings, f, indent=2, ensure_ascii=False)
    log.info("Timings written to etl_timings.json")

    log.info(f"Done in {timings['total']:.1f}s")
    loader.close()
    mongo_db.client.close()


if __name__ == "__main__":
    main()