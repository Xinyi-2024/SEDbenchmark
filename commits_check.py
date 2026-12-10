"""
Count the commits of every project in SmartSHARK and write the result to
project_commit_counts.json, which is the input of stratified_sampling.py.
"""

import json

from pymongo import MongoClient

client = MongoClient(host="localhost", port=27017)
db = client["smartshark_2_2"]

# one row per vcs_system: project name and number of commits
pipeline = [
    {"$lookup": {
        "from": "project",
        "localField": "project_id",
        "foreignField": "_id",
        "as": "project_info"
    }},
    {"$lookup": {
        "from": "commit",
        "localField": "_id",
        "foreignField": "vcs_system_id",
        "as": "commits"
    }},
    {"$project": {
        "_id": 0,
        "vcs_system_id": "$_id",
        "project_id": "$project_id",
        "project_name": {"$arrayElemAt": ["$project_info.name", 0]},
        "commit_count": {"$size": "$commits"}
    }},
    {"$sort": {"commit_count": -1}}
]

results = list(db.vcs_system.aggregate(pipeline, allowDiskUse=True))

print(f"{'rank':<6} {'project':<30} {'commits':<12} project_id")
for i, r in enumerate(results, 1):
    print(f"{i:<6} {r['project_name']:<30} {r['commit_count']:<12} {r['project_id']}")

commit_counts = [r["commit_count"] for r in results]
print()
print(f"projects: {len(results)}")
print(f"commits:  {sum(commit_counts)}")
print(f"max:      {max(commit_counts)}")
print(f"min:      {min(commit_counts)}")
print(f"mean:     {sum(commit_counts) / len(commit_counts):.0f}")

output = [
    {
        "project_name": r["project_name"],
        "project_id": str(r["project_id"]),
        "vcs_system_id": str(r["vcs_system_id"]),
        "commit_count": r["commit_count"]
    }
    for r in results
]

with open("project_commit_counts.json", "w") as f:
    json.dump(output, f, indent=2)

print("\nWritten to project_commit_counts.json")

client.close()