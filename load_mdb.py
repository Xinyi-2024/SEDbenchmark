#!/usr/bin/env python3
"""
Load a sampled tier of SmartSHARK (MongoDB, smartshark_2_2) into a benchmark
MongoDB database.

Filtering, field sets, CLI options and timing phases match load_neo.py and
load_pg.py, so the timings in etl_timings_mongo.json are comparable. The
document layout (embedded vs. separate collections) is MongoDB-specific, so
some loading steps cover more than one step of the other loaders:

    Neo4j / PostgreSQL              MongoDB
    projects + refs                 projects
    commits + fileactions + links   commits (with files[], hunks[], commit_edges)
    files, clones, issues, prs      same

The constraints and identity_indexes phases do nothing in MongoDB but are
kept so that the sum of the four phases lines up with the other loaders.
travis_builds has no counterpart in Neo4j/PG and is not loaded by default.

Usage:
    python load_mdb.py [--tier M] [--batch-size 500] [--skip-hunks]
    python load_mdb.py --only commits issues prs --no-fresh-db
"""

import argparse
import json
import logging
import os
import sys
import time
from collections import defaultdict

import bson
from bson import ObjectId
from pymongo import MongoClient, ASCENDING
from pymongo.errors import ExecutionTimeout

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
TARGET_MONGO_URI = os.environ.get("TARGET_MONGO_URI", MONGO_URI)
SOURCE_DB = "smartshark_2_2"
SAMPLING_RECORD = "sampling_record.json"
TIER = "M"
BATCH_SIZE = 500
MSG_LIMIT = 1000                # truncate commit.message; 0 = no limit
MONGO_MAX = 14 * 1024 * 1024    # stay below the 16 MB BSON document limit
FULL_DOCS = False               # True: copy whole documents instead of KEEP fields

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout),
              logging.FileHandler("etl_mongo.log")]
)
log = logging.getLogger(__name__)


# Same fields as the Neo4j/PG loaders. Alternative names (body, description,
# type, head, base) are used there as fallbacks, so they are kept if present.
KEEP = {
    "commit": ["revision_hash", "author_date", "committer_date", "message",
               "author_id", "committer_id", "vcs_system_id", "parents",
               "linked_issue_ids"],
    "issue": ["issue_system_id", "title", "desc", "description", "status",
              "resolution", "issue_type", "type", "created_at", "updated_at",
              "creator_id", "assignee_id", "reporter_id", "external_id", "issue_id"],
    "issue_comment": ["issue_id", "author_id", "created_at", "comment", "body"],
    "pull_request": ["pull_request_system_id", "title", "description", "body",
                     "state", "created_at", "updated_at", "source_branch",
                     "target_branch", "source_commit_sha", "target_commit_sha",
                     "head", "base", "creator_id", "is_draft", "is_locked",
                     "author_association", "requested_reviewer_ids",
                     "linked_user_ids"],
    "pull_request_comment": ["pull_request_id", "author_id", "created_at",
                             "author_association", "comment", "body"],
    "pull_request_review_comment": ["pull_request_review_id", "creator_id",
                                    "created_at", "author_association", "path",
                                    "comment", "body", "in_reply_to_id"],
}


def fields_proj(kind):
    if FULL_DOCS:
        return None
    return {f: 1 for f in KEEP[kind]}


def batched(iterable, n):
    buf = []
    for item in iterable:
        buf.append(item)
        if len(buf) == n:
            yield buf
            buf = []
    if buf:
        yield buf


def ext_of(path):
    return path.rsplit(".", 1)[-1] if "." in path else ""


class Sink:
    """Buffers documents per collection and writes them with insert_many."""

    def __init__(self, db, batch_sizes=None):
        self.db = db
        self.batch_sizes = batch_sizes or {}
        self.buf = defaultdict(list)
        self.counts = defaultdict(int)

    def add(self, col, doc):
        b = self.buf[col]
        b.append(doc)
        if len(b) >= self.batch_sizes.get(col, BATCH_SIZE):
            self._flush(col)

    def _flush(self, col):
        b = self.buf[col]
        if b:
            self.db[col].insert_many(b, ordered=False)
            self.counts[col] += len(b)
            self.buf[col] = []

    def flush_all(self):
        for col in list(self.buf):
            self._flush(col)


def _asc(*fields):
    return [(f, ASCENDING) for f in fields]


INDEXES = [
    ("projects", _asc("name")),
    ("projects", _asc("vcs_system.id")),
    ("projects", _asc("branches.name")),
    ("projects", _asc("tags.name")),

    ("commits", _asc("project_id", "author_date")),
    ("commits", _asc("revision_hash")),
    ("commits", _asc("project_id", "author_id")),
    ("commits", _asc("author_id")),
    ("commits", _asc("committer_id")),
    ("commits", _asc("committer_date")),
    ("commits", _asc("parents")),
    ("commits", _asc("files.path")),
    ("commits", _asc("files.extension")),
    ("commits", _asc("files.file_id")),
    ("commits", _asc("files.mode")),

    # only hunks that did not fit into their commit document
    ("hunks", _asc("file_action_id")),
    ("hunks", _asc("commit_id")),

    ("commit_edges", _asc("child_hash")),
    ("commit_edges", _asc("parent_hash")),
    ("commit_edges", _asc("project_id", "child_hash")),
    ("commit_edges", _asc("child_commit_id")),
    ("commit_edges", _asc("parent_commit_id")),

    ("files", _asc("project_id", "path")),
    ("files", _asc("extension")),

    ("clone_summaries", _asc("commit_id")),
    ("clone_summaries", _asc("project_id")),
    ("clone_summaries", _asc("clone_count")),

    ("issues", _asc("project_id", "created_at")),
    ("issues", _asc("status", "issue_type")),
    ("issues", _asc("creator_id")),
    ("issues", _asc("assignee_id")),
    ("issues", _asc("reporter_id")),
    ("issues", _asc("project_id", "external_id")),
    ("issue_comments", _asc("issue_id", "created_at")),
    ("issue_comments", _asc("author_id")),

    ("pull_requests", _asc("project_id", "created_at")),
    ("pull_requests", _asc("state")),
    ("pull_requests", _asc("creator_id")),
    ("pull_requests", _asc("reviews.creator_id")),
    ("pull_requests", _asc("reviews.state")),
    ("pull_request_comments", _asc("pull_request_id", "created_at")),
    ("pull_request_comments", _asc("author_id")),
    ("pull_request_review_comments", _asc("pull_request_id", "created_at")),
    ("pull_request_review_comments", _asc("pull_request_review_id")),
    ("pull_request_review_comments", _asc("in_reply_to_id")),
    ("pull_request_review_comments", _asc("creator_id")),

    ("travis_builds", _asc("project_id")),
    ("travis_builds", _asc("commit_id")),
]

# counterpart of the Neo4j fulltext indexes / PG GIN tsvector indexes
FULLTEXT_INDEXES = [
    ("issues", [("title", "text"), ("desc", "text")]),
    ("pull_requests", [("title", "text"), ("description", "text")]),
    ("commits", [("message", "text")]),
]

DEFAULT_STEPS = ["projects", "files", "commits", "clones", "issues", "prs"]
STEP_CHOICES = DEFAULT_STEPS + ["travis"]

STEP_COLLECTIONS = {
    "projects": ["projects"],
    "files": ["files"],
    "commits": ["commits", "hunks", "commit_edges"],
    "clones": ["clone_summaries"],
    "issues": ["issues", "issue_comments"],
    "prs": ["pull_requests", "pull_request_comments",
            "pull_request_review_comments"],
    "travis": ["travis_builds"],
}


def selected_collections(steps):
    return {c for s in steps for c in STEP_COLLECTIONS[s]}


def setup_constraints():
    log.info("Constraints: none in MongoDB, skipped")


def setup_identity_indexes():
    log.info("Identity indexes: not needed (no MERGE lookups), skipped")


def setup_indexes(tgt, steps):
    """Create indexes for the selected collections. Abort if any of them fails."""
    cols = selected_collections(steps)
    failures = []

    log.info("Creating indexes")
    for col, keys in INDEXES:
        if col not in cols:
            continue
        label = f"{col}.{[k[0] for k in keys]}"
        try:
            tgt[col].create_index(keys)
        except Exception as e:
            log.error(f"  failed {label}: {e}")
            failures.append((label, str(e)))
        else:
            log.info(f"  {label}")

    log.info("Creating text indexes")
    for col, keys in FULLTEXT_INDEXES:
        if col not in cols:
            continue
        label = f"{col}.text{[k[0] for k in keys]}"
        try:
            tgt[col].create_index(keys)
        except Exception as e:
            log.error(f"  failed {label}: {e}")
            failures.append((label, str(e)))
        else:
            log.info(f"  {label}")

    if failures:
        detail = "\n".join(f"  {n}: {err}" for n, err in failures)
        raise SystemExit(f"{len(failures)} index(es) failed, aborting:\n{detail}")


def prepare_target(tclient, tgt_name, steps, fresh_db):
    """
    By default the whole target database is dropped. With --no-fresh-db (for
    debugging single steps) only the collections of the selected steps are
    dropped.
    """
    if fresh_db:
        tclient.drop_database(tgt_name)
        log.info(f"Dropped target database {tgt_name}")
        return
    log.info("--no-fresh-db: dropping only the collections of the selected steps")
    tgt = tclient[tgt_name]
    existing = set(tgt.list_collection_names())
    for col in sorted(selected_collections(steps)):
        if col in existing:
            tgt[col].drop()
            log.info(f"  dropped {col}")
    if "clone_instances" in existing:
        log.warning("  clone_instances exists in the target database and will be "
                    "counted in the storage statistics")


def load_context(src, tier):
    with open(SAMPLING_RECORD) as f:
        record = json.load(f)

    selected = record["tiers"][tier]["projects"]
    project_ids = [ObjectId(p["project_id"]) for p in selected]
    log.info(f"Tier {tier}: {len(project_ids)} projects")

    vcs_systems = list(src["vcs_system"].find({"project_id": {"$in": project_ids}}))
    issue_syss = list(src["issue_system"].find({"project_id": {"$in": project_ids}}))
    pr_syss = list(src["pull_request_system"].find({"project_id": {"$in": project_ids}}))

    def group(docs):
        out = defaultdict(list)
        for d in docs:
            out[d["project_id"]].append(d)
        return out

    return dict(
        project_ids=project_ids,
        vcs_ids=[v["_id"] for v in vcs_systems],
        vcs_to_proj={v["_id"]: v["project_id"] for v in vcs_systems},
        vcs_by_proj=group(vcs_systems),
        issue_sys_ids=[s["_id"] for s in issue_syss],
        issue_to_proj={s["_id"]: s["project_id"] for s in issue_syss},
        issue_by_proj=group(issue_syss),
        pr_sys_ids=[s["_id"] for s in pr_syss],
        pr_to_proj={s["_id"]: s["project_id"] for s in pr_syss},
        pr_by_proj=group(pr_syss),
    )


def get_commit_index(src, ctx):
    """commit _id -> project _id for all commits of the tier (cached)."""
    idx = ctx.get("_commit_index")
    if idx is None:
        idx = {}
        for d in src["commit"].find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                    {"_id": 1, "vcs_system_id": 1}):
            idx[d["_id"]] = ctx["vcs_to_proj"].get(d.get("vcs_system_id"))
        ctx["_commit_index"] = idx
        log.info(f"  commit index: {len(idx):,}")
    return idx


def get_file_meta(src, ctx):
    """file _id -> path for all files of the tier (cached)."""
    meta = ctx.get("_file_meta")
    if meta is None:
        meta = {f["_id"]: (f.get("path") or "")
                for f in src["file"].find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                          {"_id": 1, "path": 1})}
        ctx["_file_meta"] = meta
        log.info(f"  file index: {len(meta):,}")
    return meta


def get_issue_ids(src, ctx):
    """Issue _ids of the tier, used to filter commit.linked_issue_ids (cached)."""
    ids = ctx.get("_issue_ids")
    if ids is None:
        ids = {d["_id"] for d in src["issue"].find(
            {"issue_system_id": {"$in": ctx["issue_sys_ids"]}}, {"_id": 1})}
        ctx["_issue_ids"] = ids
        log.info(f"  issue index: {len(ids):,}")
    return ids


def load_projects(src, tgt, ctx):
    log.info("Loading projects")
    commit_proj = get_commit_index(src, ctx)

    branches_by_vcs = defaultdict(list)
    for b in src["branch"].find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                {"name": 1, "vcs_system_id": 1, "commit_id": 1}):
        branches_by_vcs[b["vcs_system_id"]].append(b)
    tags_by_vcs = defaultdict(list)
    for t in src["tag"].find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                             {"name": 1, "vcs_system_id": 1, "commit_id": 1,
                              "date": 1, "tagger_id": 1}):
        tags_by_vcs[t["vcs_system_id"]].append(t)

    sink = Sink(tgt)
    n_branch = n_tag = dangling = 0
    for p in src["project"].find({"_id": {"$in": ctx["project_ids"]}}):
        doc = dict(p)
        vcs_list = ctx["vcs_by_proj"].get(p["_id"], [])
        vcs = vcs_list[0] if vcs_list else None
        doc["vcs_system"] = {
            "id": vcs["_id"], "url": vcs.get("url"),
            "repository_type": vcs.get("repository_type"),
            "last_updated": vcs.get("last_updated"),
        } if vcs else {}
        iss = (ctx["issue_by_proj"].get(p["_id"]) or [None])[0]
        doc["issue_system"] = {"id": iss["_id"]} if iss else {}
        prs = (ctx["pr_by_proj"].get(p["_id"]) or [None])[0]
        doc["pull_request_system"] = {"id": prs["_id"]} if prs else {}

        branches, tags = [], []
        for v in vcs_list:
            for b in branches_by_vcs.get(v["_id"], []):
                cid = b.get("commit_id")
                if cid is not None and cid not in commit_proj:
                    dangling += 1
                    cid = None
                branches.append({"id": b["_id"], "name": b.get("name"), "commit_id": cid})
            for t in tags_by_vcs.get(v["_id"], []):
                cid = t.get("commit_id")
                if cid is not None and cid not in commit_proj:
                    dangling += 1
                    cid = None
                tags.append({"id": t["_id"], "name": t.get("name"), "commit_id": cid,
                             "date": t.get("date"), "tagger_id": t.get("tagger_id")})
        doc["branches"], doc["tags"] = branches, tags
        n_branch += len(branches)
        n_tag += len(tags)
        sink.add("projects", doc)
    sink.flush_all()

    log.info(f"  {sink.counts['projects']:,} projects, {n_branch:,} branches, {n_tag:,} tags")
    if dangling:
        log.warning(f"  {dangling:,} branches/tags point to commits outside the tier, "
                    f"commit_id set to None")


def load_files(src, tgt, ctx):
    log.info("Loading files")
    sink = Sink(tgt)
    for f in src["file"].find({"vcs_system_id": {"$in": ctx["vcs_ids"]}}):
        doc = dict(f)
        path = doc.get("path", "") or ""
        doc["project_id"] = ctx["vcs_to_proj"].get(f.get("vcs_system_id"))
        doc["extension"] = ext_of(path)
        sink.add("files", doc)
    sink.flush_all()
    log.info(f"  {sink.counts['files']:,} files")


def _fallback_hunk(hunk_id, proj_id, commit_id, fa_id, file_id, path, content):
    return {"_id": hunk_id, "project_id": proj_id, "commit_id": commit_id,
            "file_action_id": fa_id, "file_id": file_id, "path": path,
            "content": content}


def load_commits(src, tgt, ctx, skip_hunks=False, commit_chunk=50, commit_batch=200):
    """
    Hunks are embedded in files[].hunks. If the hunks of one file action or the
    whole commit document exceed MONGO_MAX, the hunks go to the hunks collection.

    commit_chunk: commits per source query (file actions and hunks are fetched per chunk)
    commit_batch: commit documents per insert (kept small, documents can be large)
    """
    log.info("Loading commits" + (" (without hunks)" if skip_hunks else ""))
    vcs_to_proj = ctx["vcs_to_proj"]
    file_meta = get_file_meta(src, ctx)
    valid_issues = get_issue_ids(src, ctx)

    sink = Sink(tgt, {"commits": commit_batch, "hunks": commit_batch,
                      "commit_edges": 2000})
    hash_to_id = {}     # (vcs_system_id, revision_hash) -> commit _id
    parent_buf = []     # (child_id, child_hash, parent_hash, vcs_id, proj_id)
    oversized = dangling_file = dropped_links = truncated = n_files = 0

    cursor = src["commit"].find({"vcs_system_id": {"$in": ctx["vcs_ids"]}},
                                fields_proj("commit"))
    for chunk in batched(cursor, commit_chunk):
        commit_ids = [c["_id"] for c in chunk]

        fa_by_commit = defaultdict(list)
        fa_ids = []
        for fa in src["file_action"].find(
            {"commit_id": {"$in": commit_ids}},
            {"commit_id": 1, "file_id": 1, "mode": 1,
             "lines_added": 1, "lines_deleted": 1}
        ):
            fa_by_commit[fa["commit_id"]].append(fa)
            fa_ids.append(fa["_id"])

        hunks_by_fa = defaultdict(list)
        if not skip_hunks:
            for id_chunk in batched(fa_ids, 5000):
                for h in src["hunk"].find({"file_action_id": {"$in": id_chunk}},
                                          {"content": 1, "file_action_id": 1}):
                    hunks_by_fa[h["file_action_id"]].append(h)

        for commit in chunk:
            cid = commit["_id"]
            vcs_id = commit.get("vcs_system_id")
            proj_id = vcs_to_proj.get(vcs_id)
            rev = commit.get("revision_hash", "")

            doc = dict(commit)
            doc["project_id"] = proj_id
            msg = doc.get("message")
            if MSG_LIMIT and isinstance(msg, str) and len(msg) > MSG_LIMIT:
                doc["message"] = msg[:MSG_LIMIT]
                truncated += 1
            if "linked_issue_ids" in doc:
                linked = doc["linked_issue_ids"] or []
                kept = [i for i in linked if i in valid_issues]
                dropped_links += len(linked) - len(kept)
                doc["linked_issue_ids"] = kept

            hash_to_id[(vcs_id, rev)] = cid
            for ph in (doc.get("parents") or []):
                parent_buf.append((cid, rev, ph, vcs_id, proj_id))

            files_list = []
            for fa in fa_by_commit.get(cid, []):
                fid = fa.get("file_id")
                if fid is not None and fid in file_meta:
                    file_id, path = fid, file_meta[fid]
                else:
                    file_id, path = None, ""
                    if fid is not None:
                        dangling_file += 1

                raw_hunks = hunks_by_fa.get(fa["_id"], [])
                hunk_size = sum(len(h.get("content", "") or "") for h in raw_hunks)
                if hunk_size > MONGO_MAX:
                    for h in raw_hunks:
                        sink.add("hunks", _fallback_hunk(
                            h["_id"], proj_id, cid, fa["_id"], file_id, path,
                            h.get("content", "")))
                    hunks_embedded = []
                else:
                    hunks_embedded = [{"hunk_id": h["_id"], "content": h.get("content", "")}
                                      for h in raw_hunks]

                files_list.append({
                    "file_action_id": fa["_id"],
                    "file_id": file_id,
                    "path": path,
                    "extension": ext_of(path),
                    "mode": fa.get("mode"),
                    "lines_added": fa.get("lines_added", 0) or 0,
                    "lines_deleted": fa.get("lines_deleted", 0) or 0,
                    "hunks": hunks_embedded,
                })
            doc["files"] = files_list
            n_files += len(files_list)

            if len(bson.encode(doc)) > MONGO_MAX:
                for f in doc["files"]:
                    for h in f.get("hunks", []):
                        sink.add("hunks", _fallback_hunk(
                            h["hunk_id"], proj_id, cid, f["file_action_id"],
                            f["file_id"], f["path"], h.get("content", "")))
                    f["hunks"] = []
                oversized += 1

            sink.add("commits", doc)

        done = sink.counts["commits"] + len(sink.buf["commits"])
        if done % 5000 < commit_chunk:
            log.info(f"  {done:,} commits, {n_files:,} file actions")

    sink.flush_all()
    log.info(f"  {sink.counts['commits']:,} commits, {n_files:,} file actions, "
             f"{sink.counts['hunks']:,} hunks in separate collection")
    if oversized:
        log.warning(f"  {oversized} commit documents too large, hunks moved out")
    if truncated:
        log.info(f"  {truncated:,} commit messages truncated to {MSG_LIMIT} characters")
    if dangling_file:
        log.warning(f"  {dangling_file:,} file actions reference files outside the tier, "
                    f"file_id set to None")
    if dropped_links:
        log.warning(f"  {dropped_links:,} linked_issue_ids outside the tier removed")

    # Parents are resolved within the same vcs_system, so equal hashes in
    # different projects cannot be mixed up.
    t0 = time.time()
    external = 0
    for child_id, child_hash, parent_hash, vcs_id, proj_id in parent_buf:
        parent_id = hash_to_id.get((vcs_id, parent_hash))
        if parent_id is None:
            external += 1
        sink.add("commit_edges", {
            "project_id": proj_id,
            "child_hash": child_hash,
            "parent_hash": parent_hash,
            "child_commit_id": child_id,
            "parent_commit_id": parent_id,
        })
    sink.flush_all()
    log.info(f"  {sink.counts['commit_edges']:,} commit_edges in {time.time() - t0:.1f}s "
             f"({external:,} with parent outside the tier)")


def _aggregate_clone_chunk(src, chunk, agg_max_time_ms, min_chunk_size=1):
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
        return list(src["clone_instance"].aggregate(
            pipeline, allowDiskUse=True, maxTimeMS=agg_max_time_ms))
    except ExecutionTimeout:
        if len(chunk) <= min_chunk_size:
            log.error(f"  aggregation for commit_id={chunk} timed out "
                      f"(maxTimeMS={agg_max_time_ms}), aborting")
            raise
        mid = len(chunk) // 2
        log.info(f"    timeout on {len(chunk)} commits, retrying as {mid} + {len(chunk) - mid}")
        left = _aggregate_clone_chunk(src, chunk[:mid], agg_max_time_ms, min_chunk_size)
        right = _aggregate_clone_chunk(src, chunk[mid:], agg_max_time_ms, min_chunk_size)
        return left + right


def load_clones(src, tgt, ctx, commit_chunk=5000, agg_max_time_ms=600000):
    """Load per-commit clone summaries only, not the individual clone instances."""
    if "clone_instance" not in src.list_collection_names():
        log.info("No clone_instance collection in source, skipping clones")
        return
    log.info("Loading clone summaries")

    commit_proj = get_commit_index(src, ctx)
    commit_ids = list(commit_proj.keys())
    n_chunks = (len(commit_ids) + commit_chunk - 1) // commit_chunk

    sink = Sink(tgt, {"clone_summaries": 5000})
    t_start = time.time()
    for idx, chunk in enumerate(batched(commit_ids, commit_chunk)):
        t_chunk = time.time()
        for d in _aggregate_clone_chunk(src, chunk, agg_max_time_ms):
            sink.add("clone_summaries", {
                "commit_id": d["_id"],
                "project_id": commit_proj.get(d["_id"]),
                "clone_count": d.get("clone_count", 0),
                "distinct_class_count": len(d.get("distinct_classes") or []),
            })
        sink.flush_all()
        log.info(f"  chunk {idx + 1}/{n_chunks} in {time.time() - t_chunk:.1f}s, "
                 f"{sink.counts['clone_summaries']:,} summaries so far")

    log.info(f"  {sink.counts['clone_summaries']:,} clone summaries "
             f"in {time.time() - t_start:.1f}s")


def load_issues(src, tgt, ctx):
    log.info("Loading issues")
    issue_to_proj = ctx["issue_to_proj"]

    sink = Sink(tgt)
    oversized = 0
    cursor = src["issue"].find({"issue_system_id": {"$in": ctx["issue_sys_ids"]}},
                               fields_proj("issue"))
    for batch in batched(cursor, BATCH_SIZE):
        ids = [d["_id"] for d in batch]

        events = defaultdict(list)
        for e in src["event"].find({"issue_id": {"$in": ids}}):
            events[e["issue_id"]].append({
                "event_id": e["_id"], "author_id": e.get("author_id"),
                "status": e.get("status"), "old_value": e.get("old_value"),
                "new_value": e.get("new_value"), "created_at": e.get("created_at"),
            })

        id_to_proj = {}
        for d in batch:
            doc = dict(d)
            proj_id = issue_to_proj.get(d.get("issue_system_id"))
            doc["project_id"] = proj_id
            id_to_proj[d["_id"]] = proj_id
            doc["events"] = events.get(d["_id"], [])
            if len(bson.encode(doc)) > MONGO_MAX:
                doc["events"] = []
                oversized += 1
            sink.add("issues", doc)

        for c in src["issue_comment"].find({"issue_id": {"$in": ids}},
                                           fields_proj("issue_comment")):
            doc = dict(c)
            doc["project_id"] = id_to_proj.get(c.get("issue_id"))
            sink.add("issue_comments", doc)

    sink.flush_all()
    log.info(f"  {sink.counts['issues']:,} issues, "
             f"{sink.counts['issue_comments']:,} issue comments")
    if oversized:
        log.warning(f"  {oversized} issue documents too large, events dropped")


def load_pull_requests(src, tgt, ctx):
    log.info("Loading pull requests")
    pr_to_proj = ctx["pr_to_proj"]

    sink = Sink(tgt)
    reply_total = 0
    cursor = src["pull_request"].find(
        {"pull_request_system_id": {"$in": ctx["pr_sys_ids"]}}, fields_proj("pull_request"))
    for batch in batched(cursor, BATCH_SIZE):
        ids = [d["_id"] for d in batch]

        reviews_by_pr = defaultdict(list)
        review_to_pr = {}
        for r in src["pull_request_review"].find({"pull_request_id": {"$in": ids}}):
            pr_id = r.get("pull_request_id")
            review_to_pr[r["_id"]] = pr_id
            reviews_by_pr[pr_id].append({
                "review_id": r["_id"], "creator_id": r.get("creator_id"),
                "state": r.get("state"), "submitted_at": r.get("submitted_at"),
                "commit_sha": r.get("commit_sha"),
                "author_association": r.get("author_association", ""),
            })

        id_to_proj = {}
        for d in batch:
            doc = dict(d)
            proj_id = pr_to_proj.get(d.get("pull_request_system_id"))
            doc["project_id"] = proj_id
            id_to_proj[d["_id"]] = proj_id
            doc["reviews"] = reviews_by_pr.get(d["_id"], [])
            sink.add("pull_requests", doc)

        for c in src["pull_request_comment"].find({"pull_request_id": {"$in": ids}},
                                                  fields_proj("pull_request_comment")):
            doc = dict(c)
            doc["project_id"] = id_to_proj.get(c.get("pull_request_id"))
            sink.add("pull_request_comments", doc)

        # Review comments only reference their review, so pull_request_id and
        # project_id are taken from the review.
        for id_chunk in batched(list(review_to_pr.keys()), 5000):
            for rc in src["pull_request_review_comment"].find(
                {"pull_request_review_id": {"$in": id_chunk}},
                fields_proj("pull_request_review_comment")
            ):
                doc = dict(rc)
                pr_id = review_to_pr.get(rc.get("pull_request_review_id"))
                doc["pull_request_id"] = pr_id
                doc["project_id"] = id_to_proj.get(pr_id)
                if rc.get("in_reply_to_id"):
                    reply_total += 1
                sink.add("pull_request_review_comments", doc)

    sink.flush_all()
    log.info(f"  {sink.counts['pull_requests']:,} pull requests, "
             f"{sink.counts['pull_request_comments']:,} comments, "
             f"{sink.counts['pull_request_review_comments']:,} review comments "
             f"({reply_total:,} replies)")


def load_travis(src, tgt, ctx):
    log.info("Loading travis builds")
    sink = Sink(tgt)
    cursor = src["travis_build"].find({"vcs_system_id": {"$in": ctx["vcs_ids"]}})
    for batch in batched(cursor, BATCH_SIZE):
        jobs = defaultdict(list)
        for j in src["travis_job"].find({"build_id": {"$in": [b["_id"] for b in batch]}}):
            jobs[j["build_id"]].append({
                "job_id": j["_id"], "state": j.get("state"),
                "started_at": j.get("started_at"), "finished_at": j.get("finished_at")})
        for tb in batch:
            doc = dict(tb)
            doc["project_id"] = ctx["vcs_to_proj"].get(tb.get("vcs_system_id"))
            doc["revision_hash"] = ""
            doc["jobs"] = jobs.get(tb["_id"], [])
            sink.add("travis_builds", doc)
    sink.flush_all()
    log.info(f"  {sink.counts['travis_builds']:,} travis builds")


def run_load_steps(src, tgt, ctx, steps, skip_hunks):
    step_fns = {
        "projects": lambda: load_projects(src, tgt, ctx),
        "files": lambda: load_files(src, tgt, ctx),
        "commits": lambda: load_commits(src, tgt, ctx, skip_hunks),
        "clones": lambda: load_clones(src, tgt, ctx),
        "issues": lambda: load_issues(src, tgt, ctx),
        "prs": lambda: load_pull_requests(src, tgt, ctx),
        "travis": lambda: load_travis(src, tgt, ctx),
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
    global BATCH_SIZE, MSG_LIMIT, FULL_DOCS

    parser = argparse.ArgumentParser(description="Load SmartSHARK into a benchmark MongoDB")
    parser.add_argument("--tier", default=TIER)
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    parser.add_argument("--skip-hunks", action="store_true")
    parser.add_argument("--only", nargs="+", choices=STEP_CHOICES)
    parser.add_argument("--with-travis", action="store_true",
                        help="also load travis_builds (not present in Neo4j/PG)")
    parser.add_argument("--index-timing", choices=["before", "after"], default="after",
                        help="create indexes before or after loading the data")
    parser.add_argument("--mongo-db", default=None,
                        help="target database, default benchmark_mongo_<tier>")
    parser.add_argument("--msg-limit", type=int, default=MSG_LIMIT,
                        help="truncate commit messages to this length (0 = no limit)")
    parser.add_argument("--full-docs", action="store_true",
                        help="copy whole source documents instead of the KEEP fields")
    parser.add_argument("--no-fresh-db", action="store_true",
                        help="do not drop the target database (debugging only)")
    args = parser.parse_args()

    BATCH_SIZE = args.batch_size
    MSG_LIMIT = args.msg_limit
    FULL_DOCS = args.full_docs
    tgt_name = args.mongo_db or f"benchmark_mongo_{args.tier.lower()}"

    if TARGET_MONGO_URI == MONGO_URI and tgt_name == SOURCE_DB:
        raise SystemExit(f"Target database {tgt_name} is the source database, refusing to run.")

    steps = args.only or (DEFAULT_STEPS + (["travis"] if args.with_travis else []))

    log.info(f"Source: {MONGO_URI}/{SOURCE_DB}, target: {TARGET_MONGO_URI}/{tgt_name}, "
             f"tier: {args.tier}, full_docs: {FULL_DOCS}")
    log.info(f"Steps: {[s for s in STEP_CHOICES if s in steps]}")

    # socketTimeoutMS only guards against hanging reads; the clone aggregation
    # has its own maxTimeMS.
    kw = dict(connectTimeoutMS=10000, socketTimeoutMS=1800000,
              serverSelectionTimeoutMS=10000)
    sclient = MongoClient(MONGO_URI, **kw)
    tclient = MongoClient(TARGET_MONGO_URI, **kw)
    src, tgt = sclient[SOURCE_DB], tclient[tgt_name]

    prepare_target(tclient, tgt_name, steps, fresh_db=not args.no_fresh_db)

    timings = {}
    t_total_start = time.time()

    t0 = time.time()
    setup_constraints()
    timings["constraints"] = time.time() - t0

    t0 = time.time()
    setup_identity_indexes()
    timings["identity_indexes"] = time.time() - t0

    ctx = load_context(src, args.tier)

    if args.index_timing == "before":
        t0 = time.time()
        setup_indexes(tgt, steps)
        timings["indexes"] = time.time() - t0
        timings["load_data"], timings["load_data_by_step"] = run_load_steps(
            src, tgt, ctx, steps, args.skip_hunks)
    else:
        timings["load_data"], timings["load_data_by_step"] = run_load_steps(
            src, tgt, ctx, steps, args.skip_hunks)
        t0 = time.time()
        setup_indexes(tgt, steps)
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

    # document counts and storage, not part of the timed phases
    counts = {}
    log.info(f"{'collection':<38} {'documents':>12} {'indexes':>8}")
    for col in sorted(tgt.list_collection_names()):
        counts[col] = tgt[col].count_documents({})
        n_idx = len(list(tgt[col].list_indexes()))
        log.info(f"  {col:<36} {counts[col]:>12,} {n_idx:>8}")
    timings["row_counts"] = counts

    try:
        st = tgt.command("dbStats")
        timings["db_stats"] = {k: st.get(k) for k in
                               ("objects", "dataSize", "storageSize", "indexSize", "totalSize")}
        log.info(f"dbStats: {timings['db_stats']}")
    except Exception as e:
        log.warning(f"dbStats failed: {e}")

    timings["phase_sum_comparable_with_neo4j"] = phase_sum

    with open("etl_timings_mongo.json", "w") as f:
        json.dump(timings, f, indent=2, ensure_ascii=False, default=str)
    log.info("Timings written to etl_timings_mongo.json")

    log.info(f"Done in {timings['total']:.1f}s")
    sclient.close()
    tclient.close()


if __name__ == "__main__":
    main()