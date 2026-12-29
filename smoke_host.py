"""Run from an extracted Functions package against a fresh local Azurite instance."""

import json
import os
import secrets
import subprocess
import tempfile
import time
import zipfile
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import requests
from cryptography.fernet import Fernet

import database
import jobs
import staging

BASE = "http://127.0.0.1:7071"


@contextmanager
def host():
    process = subprocess.Popen(["func", "start", "--port", "7071"])
    try:
        for _ in range(120):
            if process.poll() is not None:
                raise RuntimeError("Native Functions host stopped during startup")
            try:
                if requests.get(BASE + "/api/ready", timeout=3).status_code == 200:
                    break
            except requests.ConnectionError:
                pass
            time.sleep(1)
        else:
            raise TimeoutError("Functions host not ready")
        yield
    finally:
        process.terminate()
        process.wait(timeout=30)


def direct_upload(client, directory):
    # Incompressible length is deliberate: the request must exceed the Functions
    # body limit on the wire. The ignored file need not be downloaded by the worker.
    path = directory / "export.zip"
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_STORED) as archive:
        with archive.open("ignored.bin", "w") as filler:
            block = bytes(1024 * 1024)
            for _ in range(211):
                filler.write(block)
        archive.writestr("Streaming_History_Audio_2020.json", json.dumps([{
            "master_metadata_track_name": "Track", "master_metadata_album_artist_name": "Artist",
            "ms_played": 30000, "ts": "2020-01-01T12:00:00Z",
        }]))
    size = path.stat().st_size
    assert size > 210 * 1024 * 1024
    response = client.post(BASE + "/api/spotify/upload/init", timeout=15,
                           json={"files": [{"name": path.name, "size": size}]})
    assert response.status_code == 200
    job = response.json()
    url = job["uploads"][0]["url"]
    assert urlsplit(url).hostname == "127.0.0.1" and urlsplit(url).port != 7071
    headers = {"x-ms-blob-type": "BlockBlob", "x-ms-version": "2023-11-03",
               "If-None-Match": "*", "Content-Type": "application/octet-stream"}
    with path.open("rb") as stream:
        put = requests.put(url, data=stream, headers=headers, timeout=180)
    assert put.status_code == 201
    response = client.post(BASE + "/api/spotify/upload/finalize", timeout=30,
                           json={"job_id": job["job_id"], "etags": [put.headers["ETag"]]})
    assert response.status_code == 202
    return job["job_id"]


def main():
    if Path("local.settings.json").exists() or Path(".env").exists() or database.production():
        raise RuntimeError("Run only in an isolated package without app settings")
    for key in list(os.environ):
        if key.startswith(("COSMOS_", "AzureWebJobsStorage")):
            del os.environ[key]
    with tempfile.TemporaryDirectory() as tmp, requests.Session() as client:
        database.DB_PATH = str(Path(tmp) / "smoke.db")
        os.environ.update(
            AzureWebJobsStorage="UseDevelopmentStorage=true", FUNCTIONS_WORKER_RUNTIME="python",
            DB_PATH=database.DB_PATH, LASTFM_API_KEY="fixture", SPOTIFY_CLIENT_ID="fixture",
            SPOTIFY_CLIENT_SECRET="fixture", SPOTIFY_REDIRECT_URI=BASE + "/api/spotify/callback",
            SPOTIFY_TOKEN_ENCRYPTION_KEY=Fernet.generate_key().decode(),
        )
        staging.service().create_container(staging.CONTAINER)
        for name in ("imports", "lookups", "imports-poison", "lookups-poison"):
            jobs.queue(name).create_queue()
        sid = secrets.token_urlsafe(32)
        database.create_spotify_session("fixture", sid)
        client.cookies.set("spotify_session", sid, domain="127.0.0.1", path="/")
        with host():
            for route in ("/", "/settings", "/static/favicon.svg", "/api/status"):
                assert client.get(BASE + route, timeout=10).status_code == 200
            login = client.get(BASE + "/api/spotify/login?next=/settings",
                               allow_redirects=False, timeout=10)
            assert login.status_code == 302
            state = parse_qs(urlsplit(login.headers["Location"]).query)["state"][0]
            key = direct_upload(client, Path(tmp))
        with host():
            callback = client.get(BASE + "/api/spotify/callback", allow_redirects=False,
                                  params={"state": state, "error": "access_denied"}, timeout=10)
            assert callback.status_code == 302
            assert callback.headers["Location"].endswith("/settings?spotify_error=access_denied")
            for _ in range(120):
                progress = client.get(BASE + "/api/spotify/import-progress",
                                      params={"job_id": key}, timeout=10).json()
                if not progress["active"]:
                    assert progress["stage"] == "done" and progress["imported"] == 1
                    break
                time.sleep(1)
            else:
                raise TimeoutError("Queue worker did not complete")
            result = client.get(BASE + "/api/first-listen?track=Track&artist=Artist", timeout=10)
            assert result.json()["found"]
            assert client.delete(BASE + "/api/spotify/data", timeout=10).json()["deleted"] == 1
            assert client.post(BASE + "/api/spotify/logout", timeout=10).status_code == 200
            assert not database.verify_spotify_session(sid)
        assert not list(staging.service().get_container_client(staging.CONTAINER).list_blobs())


if __name__ == "__main__":
    main()
