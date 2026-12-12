"""Snapshot collector: fetch public job boards, write raw JSONL.gz under $ROOT/raw/."""

from . import ashby, greenhouse, lever

ATS_MODULES = {"greenhouse": greenhouse, "lever": lever, "ashby": ashby}
# CLOUD_RUN_TASK_INDEX -> ats (the Cloud Run job runs 3 parallel tasks)
TASK_INDEX_TO_ATS = ["greenhouse", "lever", "ashby"]
