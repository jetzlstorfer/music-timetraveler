"""Private, create-only Spotify uploads and ETag-pinned range reads."""

import io
import os
import shutil
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path

from azure.core import MatchConditions
from azure.core.exceptions import ResourceNotFoundError
from azure.storage.blob import BlobSasPermissions, BlobServiceClient, generate_blob_sas

import database as db
import jobs

GRANT_SECONDS = 1800
MAX_BYTES = 500 * 1024 * 1024
CONTAINER = "staging"


class InvalidUpload(ValueError):
    """Only fixed, public error messages may be passed to this exception."""


@lru_cache
def service():
    account = jobs.storage_account()
    if account:
        return BlobServiceClient(f"https://{account}.blob.core.windows.net", jobs.identity())
    return BlobServiceClient.from_connection_string(os.environ["AzureWebJobsStorage"])


def _blob(job, index):
    return service().get_blob_client(CONTAINER, f"{job['id']}/{index}")


def _directory():
    return Path(db._sqlite_db_path() + ".staging")


def _path(job, index):
    return _directory() / f"{job['id']}-{index}"


def manifest(files):
    if not isinstance(files, list) or not 1 <= len(files) <= 100:
        raise InvalidUpload("Choose between 1 and 100 files.")
    result = []
    for file in files:
        if not isinstance(file, dict):
            raise InvalidUpload("Invalid file metadata.")
        name, size = file.get("name"), file.get("size")
        if not isinstance(name, str) or not name.lower().endswith((".json", ".zip")):
            raise InvalidUpload("Only JSON and ZIP files are supported.")
        if type(size) is not int or size <= 0:
            raise InvalidUpload("Every file must have a positive size.")
        result.append({"size": size, "zip": name.lower().endswith(".zip")})
    if sum(file["size"] for file in result) > MAX_BYTES:
        raise InvalidUpload("Uploads must not exceed 500 MiB in total.")
    return result


def grants(job):
    indices = range(len(job["inputs"]["files"]))
    if jobs.local():
        directory = _directory()
        directory.mkdir(mode=0o700, exist_ok=True)
        for path in directory.glob("*"):
            if path.is_file() and path.stat().st_mtime < time.time() - jobs.ACTIVE_TTL:
                path.unlink(missing_ok=True)
        return [{"url": f"/api/spotify/upload/local/{job['id']}/{i}"} for i in indices]

    client = service()
    expiry = datetime.fromtimestamp(job["inputs"]["deadline"], timezone.utc)
    if jobs.storage_account():
        start = datetime.now(timezone.utc) - timedelta(minutes=5)
        key = {"user_delegation_key": client.get_user_delegation_key(start, expiry),
               "protocol": "https"}
    else:
        # Azurite does not implement user delegation.
        key = {"account_key": client.credential.account_key}
    uploads = []
    for i in indices:
        blob = _blob(job, i)
        sas = generate_blob_sas(client.account_name, CONTAINER, blob.blob_name,
                                permission=BlobSasPermissions(create=True), expiry=expiry, **key)
        uploads.append({"url": f"{blob.url}?{sas}"})
    return uploads


def _etag(stat):
    return f'"{stat.st_mtime_ns}-{stat.st_size}"'


def put_local(job, index, stream):
    with tempfile.NamedTemporaryFile(dir=_directory(), delete=False) as temp:
        path = Path(temp.name)
        try:
            shutil.copyfileobj(stream, temp, length=1024 * 1024)
            temp.close()
            if path.stat().st_size != job["inputs"]["files"][index]["size"]:
                raise InvalidUpload("Incomplete file.")
            os.link(path, _path(job, index))
            return _etag(path.stat())
        finally:
            temp.close()
            path.unlink(missing_ok=True)


def verify(job, etags):
    files = job["inputs"]["files"]
    if not isinstance(etags, list) or len(etags) != len(files):
        raise InvalidUpload("Every file must be uploaded before finalizing.")
    for i, file in enumerate(files):
        try:
            if jobs.local():
                path = _path(job, i)
                stat = path.stat()
                size, etag = stat.st_size, _etag(stat)
            else:
                props = _blob(job, i).get_blob_properties()
                if props.blob_type != "BlockBlob":
                    raise InvalidUpload("Expected a committed block blob.")
                size, etag = props.size, props.etag
            if size != file["size"] or etags[i] not in (None, etag):
                raise InvalidUpload("File size or version has changed. Upload again.")
            file["etag"] = etag
            with open_file(job, i) as stream:
                head = stream.read(4096).lstrip()
            if not head.startswith(b"PK\x03\x04" if file["zip"] else b"["):
                raise InvalidUpload("Expected a ZIP archive or JSON array.")
        except (FileNotFoundError, ResourceNotFoundError) as exc:
            raise InvalidUpload("A file has not finished uploading.") from exc


class BlobReader(io.RawIOBase):
    """Allow ZipFile to seek without copying a 500 MiB archive to RAM or disk."""

    def __init__(self, blob, file):
        self.blob, self.file, self.position = blob, file, 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=0):
        target = (0, self.position, self.file["size"])[whence] + offset
        if target < 0:
            raise OSError("Invalid offset")
        self.position = target
        return target

    def readinto(self, buffer):
        length = min(len(buffer), self.file["size"] - self.position)
        if length <= 0:
            return 0
        data = self.blob.download_blob(
            offset=self.position, length=length, etag=self.file["etag"],
            match_condition=MatchConditions.IfNotModified,
        ).readall()
        if len(data) != length:
            raise InvalidUpload("Incomplete blob range.")
        buffer[:length] = data
        self.position += length
        return length


@contextmanager
def open_file(job, index):
    file = job["inputs"]["files"][index]
    if jobs.local():
        with _path(job, index).open("rb") as stream:
            if _etag(os.fstat(stream.fileno())) != file["etag"]:
                raise InvalidUpload("Uploaded file changed.")
            yield stream
    else:
        reader = BlobReader(_blob(job, index), file)
        with io.BufferedReader(reader, buffer_size=1024 * 1024) as stream:
            yield stream


def cleanup(job):
    for i in range(len(job["inputs"]["files"])):
        if jobs.local():
            _path(job, i).unlink(missing_ok=True)
        else:
            try:
                _blob(job, i).delete_blob()
            except ResourceNotFoundError:
                pass
