"""Root-relative file I/O that works for a local directory or gs://bucket[/prefix].

Every job takes --root; these helpers let the same code run on GCS or on sample data.
"""

from __future__ import annotations

import os
from pathlib import Path

_gcs_client = None
_TIMEOUT = (10, 30)  # (connect, read) seconds per GCS request; a stalled read retries instead of hanging 60s


def is_gcs(root: str) -> bool:
    return str(root).startswith("gs://")


def join(root: str, rel: str) -> str:
    rel = rel.lstrip("/")
    if is_gcs(root):
        return root.rstrip("/") + "/" + rel
    return str(Path(root) / rel)


def _client():
    global _gcs_client
    if _gcs_client is None:
        from google.cloud import storage  # imported lazily so local runs don't need it

        _gcs_client = storage.Client()
    return _gcs_client


def _split(uri: str):
    bucket, _, name = uri[len("gs://"):].partition("/")
    return bucket, name


def _blob(root: str, rel: str):
    bucket, name = _split(join(root, rel))
    return _client().bucket(bucket).blob(name)


def exists(root: str, rel: str) -> bool:
    if is_gcs(root):
        return _blob(root, rel).exists()
    return Path(join(root, rel)).exists()


def read_text(root: str, rel: str) -> str | None:
    """Return file contents, or None if the file does not exist."""
    if is_gcs(root):
        from google.api_core.exceptions import NotFound

        try:  # one request instead of exists() + download
            return _blob(root, rel).download_as_text(encoding="utf-8", timeout=_TIMEOUT)
        except NotFound:
            return None
    p = Path(join(root, rel))
    return p.read_text(encoding="utf-8") if p.exists() else None


def write_bytes(root: str, rel: str, data: bytes, content_type: str = "application/octet-stream") -> str:
    path = join(root, rel)
    if is_gcs(root):
        _blob(root, rel).upload_from_string(data, content_type=content_type)
    else:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, path)
    return path


def write_text(root: str, rel: str, text: str, content_type: str = "text/plain") -> str:
    return write_bytes(root, rel, text.encode("utf-8"), content_type)


def read_bytes(root: str, rel: str) -> bytes:
    if is_gcs(root):
        return _blob(root, rel).download_as_bytes()
    return Path(join(root, rel)).read_bytes()


def list_dirs(root: str, prefix: str) -> list[str]:
    """Names of the immediate sub-folders of prefix (e.g. 'snapshot_id=...' under 'raw/'), sorted."""
    prefix = prefix.rstrip("/") + "/"
    if is_gcs(root):
        bucket, base = _split(join(root, prefix))
        it = _client().list_blobs(bucket, prefix=base, delimiter="/")
        for _ in it.pages:          # prefixes are filled in while paging
            pass
        return sorted(p[len(base):].rstrip("/") for p in it.prefixes)
    base = Path(join(root, prefix))
    if not base.exists():
        return []
    return sorted(p.name for p in base.iterdir() if p.is_dir())


def find_files(root: str, prefix: str, name: str) -> list[str]:
    """Root-relative paths of files called `name` anywhere under prefix (one listing call on GCS)."""
    prefix = prefix.rstrip("/") + "/"
    if is_gcs(root):
        bucket, base = _split(join(root, prefix))
        _, root_prefix = _split(root.rstrip("/") + "/")
        blobs = _client().list_blobs(bucket, prefix=base, match_glob=f"**/{name}", timeout=_TIMEOUT)
        return [b.name[len(root_prefix):] for b in blobs]
    base = Path(join(root, prefix))
    if not base.exists():
        return []
    r = Path(root)
    return [p.relative_to(r).as_posix() for p in base.rglob(name) if p.is_file()]


def list_files(root: str, prefix: str) -> list[str]:
    """Root-relative paths of all files under prefix."""
    if is_gcs(root):
        bucket, base = _split(join(root, prefix))
        root_bucket, root_prefix = _split(root.rstrip("/") + "/")
        out = []
        for b in _client().list_blobs(bucket, prefix=base):
            out.append(b.name[len(root_prefix):])
        return out
    base = Path(join(root, prefix))
    if not base.exists():
        return []
    r = Path(root)
    return [p.relative_to(r).as_posix() for p in base.rglob("*") if p.is_file()]
