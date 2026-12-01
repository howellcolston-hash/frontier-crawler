"""Where engine files live. Three stores with one interface: a local directory, a Hugging Face dataset repo, and an
S3-compatible bucket (Backblaze B2).

Input contract:
    store.put_many([(local_path, remote_path), ...], message)   upload or copy. Hub: all or nothing per call (a commit is tried
                                                                3 times). S3: one file at a time in the order given (each tried
                                                                3 times), so callers list files that point to others last
    store.get(remote_path, local_path) -> bool                  False when the remote file does not exist
    store.list(prefix) -> list of remote paths under that folder
    store.delete([remote_path, ...], message)                   remove files; a missing one is no error
Remote paths are POSIX, relative, and never start with a slash.
A Hugging Face call is one commit per put_many, so callers batch files (a repo slows after a few thousand commits).
LaneStore(store, lane) is the same store with the crawl state (state/) moved to state/lanes/<lane>/.
"""

from __future__ import annotations

import os
import shutil
import time
from pathlib import Path
from typing import Any, List, Optional, Protocol, Sequence, Tuple

COMMIT_TRIES = 3          # PROVISIONAL: tries of one Hugging Face commit
COMMIT_BACKOFF_S = 5.0    # PROVISIONAL: wait before the second try; doubled before the third


def _check(remote: str) -> str:
    if not remote or remote.startswith("/") or ".." in Path(remote).parts:
        raise ValueError(f"bad remote path: {remote!r}")
    return remote


class Store(Protocol):
    def put_many(self, files: Sequence[Tuple[Path, str]], message: str) -> None: ...

    def get(self, remote: str, local: Path) -> bool: ...

    def list(self, prefix: str) -> List[str]: ...

    def delete(self, remotes: Sequence[str], message: str) -> None: ...


class LocalStore:
    """A directory. Used for tests and for runs with no Hugging Face token."""

    def __init__(self, root: Path) -> None:
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)

    def put_many(self, files: Sequence[Tuple[Path, str]], message: str = "") -> None:
        for local, remote in files:
            target = self._root / _check(remote)
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp = target.with_name(f".{target.name}.tmp-{os.getpid()}")
            shutil.copyfile(local, tmp)
            os.replace(tmp, target)

    def get(self, remote: str, local: Path) -> bool:
        source = self._root / _check(remote)
        if not source.is_file():
            return False
        Path(local).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, local)
        return True

    def list(self, prefix: str) -> List[str]:
        base = self._root / _check(prefix)
        if not base.is_dir():
            return []
        return sorted(
            path.relative_to(self._root).as_posix()
            for path in base.rglob("*")
            if path.is_file() and not path.name.startswith(".")
        )

    def delete(self, remotes: Sequence[str], message: str = "") -> None:
        for remote in remotes:
            (self._root / _check(remote)).unlink(missing_ok=True)


class HubStore:
    """A Hugging Face dataset repo. The token comes from the caller, never from a file or a URL."""

    def __init__(self, repo_id: str, token: str, api: Optional[Any] = None) -> None:
        if not repo_id or not token:
            raise ValueError("repo_id and token are required")
        self._repo_id = repo_id
        if api is None:
            from huggingface_hub import HfApi

            api = HfApi(token=token)
        self._api = api

    def put_many(self, files: Sequence[Tuple[Path, str]], message: str) -> None:
        from huggingface_hub import CommitOperationAdd

        if not files:
            return
        operations = [
            CommitOperationAdd(path_in_repo=_check(remote), path_or_fileobj=str(local)) for local, remote in files
        ]
        for attempt in range(COMMIT_TRIES):
            try:
                self._api.create_commit(
                    repo_id=self._repo_id,
                    repo_type="dataset",
                    operations=operations,
                    commit_message=message or "engine: add files",
                )
                return
            except Exception:
                # The final commit carries the run's state: one transient Hub error must not lose it.
                if attempt == COMMIT_TRIES - 1:
                    raise
                time.sleep(COMMIT_BACKOFF_S * 2 ** attempt)

    def get(self, remote: str, local: Path) -> bool:
        from huggingface_hub.errors import EntryNotFoundError

        local = Path(local)
        staging = local.parent / f".hub-{os.getpid()}"
        try:
            fetched = self._api.hf_hub_download(
                repo_id=self._repo_id,
                repo_type="dataset",
                filename=_check(remote),
                local_dir=str(staging),
            )
        except EntryNotFoundError:
            return False
        local.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(fetched, local)
        shutil.rmtree(staging, ignore_errors=True)
        return True

    def list(self, prefix: str) -> List[str]:
        from huggingface_hub.errors import EntryNotFoundError

        try:
            entries = list(
                self._api.list_repo_tree(
                    repo_id=self._repo_id,
                    repo_type="dataset",
                    path_in_repo=_check(prefix),
                    recursive=True,
                )
            )
        except EntryNotFoundError:
            return []
        # Folders have no size attribute. Only files are returned.
        return sorted(entry.path for entry in entries if getattr(entry, "size", None) is not None)

    def delete(self, remotes: Sequence[str], message: str = "") -> None:
        from huggingface_hub import CommitOperationDelete

        held = {path for folder in {_check(r).rsplit("/", 1)[0] for r in remotes} for path in self.list(folder)}
        operations = [CommitOperationDelete(path_in_repo=remote) for remote in remotes if remote in held]
        if operations:
            self._api.create_commit(repo_id=self._repo_id, repo_type="dataset", operations=operations,
                                    commit_message=message or "engine: delete files")


class S3Store:
    """An S3-compatible bucket, through pyarrow's filesystem (no other dependency). The keys come from the caller, never from
    a file or a URL. Errors name the operation and the top folder only: the endpoint, the bucket and the rest of a path stay
    out of logs.
    shortcut: the region is read from a B2-style endpoint (s3.<region>.backblazeb2.com); pass region for any other."""

    def __init__(self, bucket: str, fs: Optional[Any] = None, *, endpoint: str = "", key_id: str = "", secret: str = "",
                 region: str = "") -> None:
        if not bucket:
            raise ValueError("bucket is required")
        if fs is None:
            from urllib.parse import urlparse

            from pyarrow import fs as pafs

            if not (endpoint and key_id and secret):
                raise ValueError("endpoint, key_id and secret are required")
            url = urlparse(endpoint if "://" in endpoint else f"https://{endpoint}")
            host = url.netloc
            region = region or (host.split(".")[1] if host.startswith("s3.") and host.count(".") >= 2 else "us-east-1")
            fs = pafs.S3FileSystem(access_key=key_id, secret_key=secret, endpoint_override=host, scheme=url.scheme,
                                   region=region)
        self._fs, self._bucket = fs, bucket.strip("/")

    def _path(self, remote: str) -> str:
        return f"{self._bucket}/{_check(remote)}"

    def _fail(self, what: str, remote: str, exc: BaseException) -> OSError:
        return OSError(f"store: {what} failed under {remote.split('/', 1)[0]}/ ({type(exc).__name__})")

    def put_many(self, files: Sequence[Tuple[Path, str]], message: str = "") -> None:
        for local, remote in files:
            path = self._path(remote)
            for attempt in range(COMMIT_TRIES):
                try:
                    if self._fs.type_name != "s3":   # a local or mock filesystem (tests) needs the folder; S3 has none
                        self._fs.create_dir(path.rsplit("/", 1)[0], recursive=True)
                    # shortcut: pyarrow has no abort, so a copy that fails midway is closed and may leave a cut file under
                    # this name until a retry overwrites it; a cut Parquet file fails loudly on read (no footer). Upgrade to
                    # boto3's abort_multipart_upload if one is ever seen.
                    with open(local, "rb") as source, self._fs.open_output_stream(path) as target:
                        shutil.copyfileobj(source, target, 1 << 23)
                    break
                except OSError as exc:
                    # The final upload carries the run's state: one transient error must not lose it.
                    if attempt == COMMIT_TRIES - 1:
                        raise self._fail("upload", remote, exc) from None
                    time.sleep(COMMIT_BACKOFF_S * 2 ** attempt)

    def get(self, remote: str, local: Path) -> bool:
        local = Path(local)
        local.parent.mkdir(parents=True, exist_ok=True)
        tmp = local.with_name(f".{local.name}.tmp-{os.getpid()}")
        try:
            with self._fs.open_input_stream(self._path(remote)) as source, open(tmp, "wb") as target:
                shutil.copyfileobj(source, target, 1 << 23)
        except FileNotFoundError:
            tmp.unlink(missing_ok=True)
            return False
        except OSError as exc:
            tmp.unlink(missing_ok=True)
            raise self._fail("download", remote, exc) from None
        os.replace(tmp, local)
        return True

    def list(self, prefix: str) -> List[str]:
        from pyarrow import fs as pafs

        base = self._path(prefix.rstrip("/"))
        try:
            infos = self._fs.get_file_info(pafs.FileSelector(base, recursive=True, allow_not_found=True))
        except OSError as exc:
            raise self._fail("list", prefix, exc) from None
        cut = len(self._bucket) + 1
        return sorted(info.path[cut:] for info in infos if info.type == pafs.FileType.File)

    def delete(self, remotes: Sequence[str], message: str = "") -> None:
        # On B2 a delete by name hides the newest version; the bucket's lifecycle rule removes hidden versions a day later.
        for remote in remotes:
            try:
                self._fs.delete_file(self._path(remote))
            except FileNotFoundError:
                pass
            except OSError as exc:
                raise self._fail("delete", remote, exc) from None


class LaneStore:
    """A store whose crawl state (state/...) lives under state/lanes/<lane>/, so a lane's crawl (`crawl --lane`, on another
    machine and schedule) keeps its own queue, lines, hosts and hashes and never overwrites the main crawl's. Tables, cold
    manifests and models are shared: their files are named by run id, so two runs never write the same one."""

    def __init__(self, store: Store, lane: str) -> None:
        if not lane or "/" in lane or lane in (".", ".."):
            raise ValueError("bad lane")
        self._store, self._prefix = store, f"state/lanes/{lane}/"

    def _map(self, remote: str) -> str:
        return self._prefix + remote[len("state/"):] if remote.startswith("state/") else remote

    def put_many(self, files: Sequence[Tuple[Path, str]], message: str) -> None:
        self._store.put_many([(local, self._map(remote)) for local, remote in files], message)

    def get(self, remote: str, local: Path) -> bool:
        return self._store.get(self._map(remote), local)

    def delete(self, remotes: Sequence[str], message: str = "") -> None:
        self._store.delete([self._map(remote) for remote in remotes], message)

    def list(self, prefix: str) -> List[str]:
        mapped = self._map(prefix.rstrip("/") + "/").rstrip("/")
        found = self._store.list(mapped)
        return ["state/" + r[len(self._prefix):] if r.startswith(self._prefix) else r for r in found]
