"""Minimal anonymous access to the public OEDI S3 bucket (no AWS account or boto3 needed)."""

from __future__ import annotations

import re
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from .config import S3_BUCKET_URL, local_path

_RETRIES = 5


@dataclass(frozen=True)
class S3Object:
    key: str
    size: int  # bytes to fetch (the whole object, or a prefix of it)
    dest: Path | None = None  # cache path; defaults to local_path(key)

    @property
    def path(self) -> Path:
        return self.dest or local_path(self.key)


def _url(key: str) -> str:
    return f"{S3_BUCKET_URL}/{urllib.parse.quote(key)}"


def _get(url: str, headers: dict[str, str] | None = None, timeout: int = 120) -> bytes:
    for attempt in range(_RETRIES):
        try:
            req = urllib.request.Request(url, headers=headers or {})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except Exception:
            if attempt == _RETRIES - 1:
                raise
            time.sleep(2**attempt)
    raise RuntimeError("unreachable")


def list_objects(prefix: str) -> list[S3Object]:
    """List every object under a prefix (handles pagination)."""
    objects: list[S3Object] = []
    token = None
    while True:
        params = {"list-type": "2", "prefix": prefix}
        if token:
            params["continuation-token"] = token
        xml = _get(f"{S3_BUCKET_URL}/?{urllib.parse.urlencode(params)}").decode()
        for block in re.findall(r"<Contents>(.*?)</Contents>", xml, re.S):
            key = re.search(r"<Key>(.*?)</Key>", block).group(1)
            size = int(re.search(r"<Size>(\d+)</Size>", block).group(1))
            if not key.endswith("/"):
                objects.append(S3Object(key, size))
        match = re.search(r"<NextContinuationToken>(.*?)</NextContinuationToken>", xml)
        if not match:
            return objects
        token = match.group(1)


def csv_prefix_until(obj: S3Object, cutoff: datetime, dest: Path) -> S3Object:
    """For a time-sorted CSV, find how many leading bytes hold rows before `cutoff`.

    Binary-searches the file with small range requests, so only the needed rows are
    downloaded (e.g. 2017-2018 out of a 2017-2023 file).
    """

    def first_ts_after(offset: int) -> tuple[int, datetime | None]:
        chunk = _get(_url(obj.key), {"Range": f"bytes={offset}-{offset + 65535}"})
        start = chunk.index(b"\n") + 1  # skip the header (offset 0) or a partial line
        line = chunk[start:].split(b"\n", 1)[0]
        if not line:
            return offset + start, None
        return offset + start, datetime.fromisoformat(line.split(b",", 1)[0].decode())

    lo, hi = 0, obj.size  # invariant: the cut point lies in [lo, hi]
    while hi - lo > 65536:
        mid = (lo + hi) // 2
        _, ts = first_ts_after(mid)
        if ts is None or ts >= cutoff:
            hi = mid
        else:
            lo = mid
    # Scan forward line by line from lo to the exact first row >= cutoff.
    chunk = _get(_url(obj.key), {"Range": f"bytes={lo}-{min(hi + 131072, obj.size - 1)}"})
    pos = chunk.index(b"\n") + 1  # skip the header (lo == 0) or a partial line
    while pos < len(chunk):
        end = chunk.find(b"\n", pos)
        if end == -1:
            break
        ts = datetime.fromisoformat(chunk[pos:end].split(b",", 1)[0].decode())
        if ts >= cutoff:
            return S3Object(obj.key, lo + pos, dest)
        pos = end + 1
    return S3Object(obj.key, obj.size, dest)


def download(obj: S3Object) -> tuple[Path, bool]:
    """Download the first obj.size bytes of an object into the cache. Returns (path, downloaded?).

    Skips files already cached at the expected size. Writes to a .part file first and resumes
    a partial .part with an HTTP Range request, so interrupted runs pick up where they stopped.
    """
    dest = obj.path
    if dest.exists() and dest.stat().st_size == obj.size:
        return dest, False
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    for attempt in range(_RETRIES):
        try:
            have = tmp.stat().st_size if tmp.exists() else 0
            if have > obj.size:
                tmp.unlink()
                have = 0
            if have < obj.size:
                req = urllib.request.Request(_url(obj.key), headers={"Range": f"bytes={have}-{obj.size - 1}"})
                with urllib.request.urlopen(req, timeout=120) as resp, open(tmp, "ab") as fh:
                    while chunk := resp.read(1 << 20):
                        fh.write(chunk)
            if tmp.stat().st_size != obj.size:
                raise OSError(f"incomplete download of {obj.key}")
            tmp.replace(dest)
            return dest, True
        except Exception:
            if attempt == _RETRIES - 1:
                raise
            time.sleep(2**attempt)
    raise RuntimeError("unreachable")


def download_many(objects: list[S3Object], workers: int = 16, label: str = "") -> None:
    total = sum(o.size for o in objects)
    done_bytes = fetched = 0
    started = time.time()
    with ThreadPoolExecutor(workers) as pool:
        futures = {pool.submit(download, o): o for o in objects}
        for i, fut in enumerate(as_completed(futures), 1):
            _, was_downloaded = fut.result()
            fetched += was_downloaded
            done_bytes += futures[fut].size
            if i % 100 == 0 or i == len(objects) or futures[fut].size > 20e6:
                elapsed = time.time() - started
                print(
                    f"  {label}: {i}/{len(objects)} files, {done_bytes / 1e9:.2f}/{total / 1e9:.2f} GB "
                    f"({fetched} downloaded, {i - fetched} already cached) {elapsed:.0f}s",
                    flush=True,
                )
