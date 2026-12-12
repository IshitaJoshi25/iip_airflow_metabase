"""Object storage (MinIO / S3) access and the raw-layer key layout.

Raw layout (immutable - objects are never overwritten):

  raw/iip/frequency=monthly/year=2026/month=10/ingestion_ts=20261211T060102123456Z/
        response.json             <- page 1, original bytes from the API
        response_page_002.json    <- further pages, if any
        _metadata.json            <- ingestion metadata; written LAST = "folder complete" marker
  raw/iip/frequency=annually/financial_year=2025-26/ingestion_ts=.../...

Annual data is partitioned by financial_year (e.g. 2025-26) because that is what
the API's annual ``year`` field actually contains.
"""
from __future__ import annotations

import io
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Protocol

from src.utils.config import MinioSettings
from src.utils.logger import get_logger

log = get_logger("minio_writer")

METADATA_FILE = "_metadata.json"


class ObjectAlreadyExistsError(Exception):
    """Raised instead of silently overwriting an immutable raw object."""


@dataclass
class ObjectInfo:
    key: str
    size: int
    etag: str | None = None


class Storage(Protocol):
    def ensure_bucket(self) -> None: ...
    def put_bytes(self, key: str, data: bytes, content_type: str = ..., overwrite: bool = ...) -> None: ...
    def get_bytes(self, key: str) -> bytes: ...
    def exists(self, key: str) -> bool: ...
    def list_objects(self, prefix: str) -> list[ObjectInfo]: ...
    def delete_prefix(self, prefix: str) -> int: ...


class JsonStorageMixin:
    def put_json(self, key: str, obj, overwrite: bool = True) -> None:
        data = json.dumps(obj, ensure_ascii=False, default=str, indent=None).encode("utf-8")
        self.put_bytes(key, data, "application/json", overwrite=overwrite)

    def get_json(self, key: str):
        return json.loads(self.get_bytes(key).decode("utf-8"))


class MinioStorage(JsonStorageMixin):
    def __init__(self, settings: MinioSettings, client=None):
        from minio import Minio  # imported lazily so unit tests need no MinIO

        self.bucket = settings.bucket
        self.client = client or Minio(
            settings.endpoint,
            access_key=settings.access_key,
            secret_key=settings.secret_key,
            secure=settings.secure,
        )

    def ensure_bucket(self) -> None:
        if not self.client.bucket_exists(self.bucket):
            self.client.make_bucket(self.bucket)
            log.info("Created bucket %s", self.bucket)

    def exists(self, key: str) -> bool:
        from minio.error import S3Error

        try:
            self.client.stat_object(self.bucket, key)
            return True
        except S3Error as exc:
            if exc.code in ("NoSuchKey", "NoSuchObject", "NotFound"):
                return False
            raise

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/json",
                  overwrite: bool = True) -> None:
        if not overwrite and self.exists(key):
            raise ObjectAlreadyExistsError(f"Refusing to overwrite s3://{self.bucket}/{key}")
        self.client.put_object(self.bucket, key, io.BytesIO(data), length=len(data),
                               content_type=content_type)

    def get_bytes(self, key: str) -> bytes:
        resp = self.client.get_object(self.bucket, key)
        try:
            return resp.read()
        finally:
            resp.close()
            resp.release_conn()

    def list_objects(self, prefix: str) -> list[ObjectInfo]:
        return [ObjectInfo(o.object_name, o.size, (o.etag or "").strip('"'))
                for o in self.client.list_objects(self.bucket, prefix=prefix, recursive=True)]

    def delete_prefix(self, prefix: str) -> int:
        from minio.deleteobjects import DeleteObject

        keys = [DeleteObject(o.key) for o in self.list_objects(prefix)]
        errors = list(self.client.remove_objects(self.bucket, keys))
        if errors:
            raise RuntimeError(f"Failed deleting {len(errors)} objects under {prefix}: {errors[:3]}")
        return len(keys)


class LocalFileStorage(JsonStorageMixin):
    """Same behaviour as MinioStorage, but objects are files under ``root/bucket``.

    Lets the raw layer be built without Docker; the folder can later be copied
    into MinIO unchanged (scripts/sync_local_raw_to_minio.py).
    """

    def __init__(self, root, bucket: str):
        from pathlib import Path

        self.bucket = bucket
        self.base = Path(root) / bucket

    def _path(self, key: str):
        return self.base.joinpath(*key.split("/"))

    def ensure_bucket(self) -> None:
        self.base.mkdir(parents=True, exist_ok=True)

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/json",
                  overwrite: bool = True) -> None:
        path = self._path(key)
        if not overwrite and path.exists():
            raise ObjectAlreadyExistsError(f"Refusing to overwrite {path}")
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_bytes(data)
        tmp.replace(path)          # atomic: readers never see a half-written file

    def get_bytes(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def list_objects(self, prefix: str) -> list[ObjectInfo]:
        if not self.base.exists():
            return []
        out = []
        for p in sorted(self.base.rglob("*")):
            if p.is_file() and not p.name.endswith(".tmp"):
                key = p.relative_to(self.base).as_posix()
                if key.startswith(prefix):
                    out.append(ObjectInfo(key, p.stat().st_size, None))
        return out

    def delete_prefix(self, prefix: str) -> int:
        objs = self.list_objects(prefix)
        for o in objs:
            self._path(o.key).unlink()
        # remove now-empty folders under the prefix
        root = self._path(prefix.rstrip("/")) if prefix else self.base
        if root.is_dir():
            for d in sorted((d for d in root.rglob("*") if d.is_dir()), key=lambda d: len(d.parts), reverse=True):
                if not any(d.iterdir()):
                    d.rmdir()
            # also remove empty parents up to the bucket folder
            while root != self.base and root.is_dir() and not any(root.iterdir()):
                root.rmdir()
                root = root.parent
        return len(objs)


class InMemoryStorage(JsonStorageMixin):
    """Test double with the same behaviour as MinioStorage (used by unit tests)."""

    def __init__(self):
        self.objects: dict[str, bytes] = {}

    def ensure_bucket(self) -> None:
        pass

    def exists(self, key: str) -> bool:
        return key in self.objects

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/json",
                  overwrite: bool = True) -> None:
        if not overwrite and key in self.objects:
            raise ObjectAlreadyExistsError(key)
        self.objects[key] = bytes(data)

    def get_bytes(self, key: str) -> bytes:
        return self.objects[key]

    def list_objects(self, prefix: str) -> list[ObjectInfo]:
        return [ObjectInfo(k, len(v), str(hash(v))) for k, v in sorted(self.objects.items())
                if k.startswith(prefix)]

    def delete_prefix(self, prefix: str) -> int:
        keys = [k for k in self.objects if k.startswith(prefix)]
        for k in keys:
            del self.objects[k]
        return len(keys)


# ---------------------------------------------------------------- key layout
def ingestion_ts_label(ts: datetime) -> str:
    return ts.strftime("%Y%m%dT%H%M%S%fZ")


def partition_path(frequency: str, partition: dict) -> str:
    if frequency == "Monthly":
        return f"frequency=monthly/year={int(partition['year'])}/month={int(partition['month']):02d}"
    if frequency == "Annually":
        return f"frequency=annually/financial_year={partition['financial_year']}"
    raise ValueError(f"Unknown frequency {frequency}")


def raw_folder(raw_prefix: str, frequency: str, partition: dict, ts: datetime) -> str:
    return f"{raw_prefix.rstrip('/')}/{partition_path(frequency, partition)}/ingestion_ts={ingestion_ts_label(ts)}/"


def page_object_name(page: int) -> str:
    return "response.json" if page == 1 else f"response_page_{page:03d}.json"


def group_raw_folders(objects: Iterable[ObjectInfo]) -> dict[str, list[ObjectInfo]]:
    """Group raw objects by ingestion folder (everything up to and including ``ingestion_ts=...``)."""
    folders: dict[str, list[ObjectInfo]] = {}
    for obj in objects:
        marker = obj.key.find("/ingestion_ts=")
        if marker < 0:
            continue
        end = obj.key.find("/", marker + 1)
        folders.setdefault(obj.key[: end + 1], []).append(obj)
    return folders
