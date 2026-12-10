"""
Stratified random sampling of SmartSHARK projects into four tiers.

Reads project_commit_counts.json (from commits_check.py) and writes
sampling_record.json, which the load scripts use to select the projects.

The outlier project (jena) is only included in F. The remaining projects are
sorted by commit count and split into three strata (top, middle, bottom).
Each tier takes a fixed number of projects from every stratum, and the
smaller tiers are prefixes of the larger ones, so S, M, L and F are nested:

    S: 3 + 4 + 3    = 10
    M: 8 + 9 + 8    = 25
    L: 17 + 16 + 17 = 50
    F: all projects + outlier
"""

import json
import random

SEED = 42
OUTLIER_PROJECT_ID = "5cb58add0da3ef7463511086"   # jena

with open("project_commit_counts.json", "r") as f:
    all_projects = json.load(f)

print(f"{len(all_projects)} projects")

outlier = [p for p in all_projects if p["project_id"] == OUTLIER_PROJECT_ID]
normal = [p for p in all_projects if p["project_id"] != OUTLIER_PROJECT_ID]

assert len(outlier) == 1, "outlier project not found, check OUTLIER_PROJECT_ID"
print(f"outlier: {outlier[0]['project_name']} ({outlier[0]['commit_count']} commits), F only")
print(f"remaining: {len(normal)} projects\n")

# three strata of (nearly) equal size by commit count
normal_sorted = sorted(normal, key=lambda x: x["commit_count"], reverse=True)

n = len(normal_sorted)
top_end = n // 3
mid_end = n // 3 * 2

top_layer = normal_sorted[:top_end]
middle_layer = normal_sorted[top_end:mid_end]
bottom_layer = normal_sorted[mid_end:]

print(f"top    ({len(top_layer)}): {top_layer[-1]['commit_count']} - {top_layer[0]['commit_count']} commits")
print(f"middle ({len(middle_layer)}): {middle_layer[-1]['commit_count']} - {middle_layer[0]['commit_count']} commits")
print(f"bottom ({len(bottom_layer)}): {bottom_layer[-1]['commit_count']} - {bottom_layer[0]['commit_count']} commits\n")

random.seed(SEED)
random.shuffle(top_layer)
random.shuffle(middle_layer)
random.shuffle(bottom_layer)

S_projects = top_layer[:3] + middle_layer[:4] + bottom_layer[:3]
M_projects = top_layer[:8] + middle_layer[:9] + bottom_layer[:8]
L_projects = top_layer[:17] + middle_layer[:16] + bottom_layer[:17]
F_projects = normal_sorted + outlier


def ids(projects):
    return set(p["project_id"] for p in projects)


assert ids(S_projects).issubset(ids(M_projects)), "S is not a subset of M"
assert ids(M_projects).issubset(ids(L_projects)), "M is not a subset of L"
assert ids(L_projects).issubset(ids(F_projects)), "L is not a subset of F"

tiers = [("S", S_projects), ("M", M_projects), ("L", L_projects), ("F", F_projects)]

for tier_name, projects in tiers:
    total_commits = sum(p["commit_count"] for p in projects)
    names = [p["project_name"] for p in projects]
    print(f"{tier_name}: {len(projects)} projects, {total_commits} commits")
    print(f"  {', '.join(names)}\n")


def summary(p):
    return {"project_name": p["project_name"], "project_id": p["project_id"],
            "commit_count": p["commit_count"]}


sampling_record = {
    "seed": SEED,
    "description": "Stratified random sampling for SmartSHARK benchmark",
    "outlier": {
        "project_name": outlier[0]["project_name"],
        "project_id": outlier[0]["project_id"],
        "commit_count": outlier[0]["commit_count"],
        "note": "Only included in F tier due to extreme size"
    },
    "strata": {
        "top": [summary(p) for p in top_layer],
        "middle": [summary(p) for p in middle_layer],
        "bottom": [summary(p) for p in bottom_layer],
    },
    "tiers": {}
}

for tier_name, projects in tiers:
    sampling_record["tiers"][tier_name] = {
        "project_count": len(projects),
        "total_commits": sum(p["commit_count"] for p in projects),
        "projects": [
            {
                "project_name": p["project_name"],
                "project_id": p["project_id"],
                "vcs_system_id": p["vcs_system_id"],
                "commit_count": p["commit_count"]
            }
            for p in projects
        ]
    }

with open("sampling_record.json", "w") as f:
    json.dump(sampling_record, f, indent=2)

print("Written to sampling_record.json")