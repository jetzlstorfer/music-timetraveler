"""Short-lived, versioned work records. Queue messages carry only the random id."""

import hashlib
import os
import re
import secrets
import time
from contextlib import contextmanager
from functools import lru_cache

from azure.identity import ManagedIdentityCredential
from azure.storage.queue import QueueClient

import database as db

LEASE = 120
MAX_ATTEMPTS = 5
ACTIVE_TTL = 24 * 3600


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def put_state(state, verifier, next_path, ttl):
    db.write_job({"id": "oauth-" + digest(state), "code_verifier": verifier,
                  "next_path": next_path, "ttl": ttl, "expires": time.time() + ttl})


def consume_state(state):
    doc = db.read_job("oauth-" + digest(state))
    if doc:
        try:
            db.write_job(doc, delete=True)
        except db.JobConflict:
            return None
    return doc


def subject(kind, user):
    return kind + "-" + digest(db._normalize_lookup_value(user))


def create(kind, owner, user, inputs, **progress):
    now = time.time()
    job = {
        "id": secrets.token_hex(16), "kind": kind, "owner": owner,
        "subject": subject(kind, user), "inputs": inputs,
        "attempt": 0, "lease": 0, "ttl": ACTIVE_TTL, "expires": now + ACTIVE_TTL,
        "progress": {"created_at": now, "updated_at": now, "active": True, **progress},
    }
    db.write_job(job)
    return job


def get(key, kind):
    if not isinstance(key, str) or not re.fullmatch("[0-9a-f]{32}", key):
        return None
    job = db.read_job(key)
    return job if job and job["kind"] == kind else None


def update(job, **fields):
    now = time.time()
    if job["expires"] <= now:
        raise db.JobConflict
    progress = dict(job["progress"], **fields, updated_at=now)
    if not progress["active"]:
        job["ttl"] = 600 if job["kind"] == "imports" else 300
        job["lease"] = 0
    elif job["lease"]:
        job["lease"] = now + LEASE
    job["expires"] = now + job["ttl"]
    job["progress"] = progress
    db.write_job(job)


def fail(job, message, stage="error"):
    if job["kind"] == "lookups":
        update(job, active=False, stage=stage, status="Lookup failed",
               detail=message, result={"error": message})
    else:
        update(job, active=False, stage=stage, error=message)


@contextmanager
def write_guard(subject_id, job=None):
    """Serialize deletion and short data writes; fence retries predating a wipe."""
    key = "guard-" + subject_id
    now = time.time()
    guard = db.read_job(key) or {"id": key, "deleted": 0, "lease": 0}
    if guard["lease"] > now:
        raise Busy
    if job and job["progress"]["created_at"] <= guard["deleted"]:
        raise db.JobConflict
    guard.update(lease=now + LEASE, expires=now + 2 * ACTIVE_TTL, ttl=2 * ACTIVE_TTL)
    if job is None:
        guard["deleted"] = now
    try:
        db.write_job(guard)
    except db.JobConflict as exc:
        raise Busy from exc
    try:
        if job:
            update(job)  # Check the job version before writing any history.
        yield
    finally:
        guard["lease"] = 0
        db.write_job(guard)


class Busy(Exception):
    """A different worker owns the lease. Retry after the visibility timeout."""


def storage_account():
    account = os.getenv("AzureWebJobsStorage__accountName")
    if not account and db.production():
        raise RuntimeError("Managed identity storage must be configured")
    return account


def local():
    return not storage_account() and not os.getenv("AzureWebJobsStorage")


@lru_cache
def identity():
    return ManagedIdentityCredential()


@lru_cache
def queue(kind):
    account = storage_account()
    if account:
        return QueueClient(f"https://{account}.queue.core.windows.net", kind, credential=identity())
    return QueueClient.from_connection_string(os.environ["AzureWebJobsStorage"], kind)


def enqueue(job, worker):
    if local():
        # Plain Flask development: no detached work or emulator required.
        worker(job["id"], job["kind"])
    else:
        queue(job["kind"]).send_message(job["id"], time_to_live=ACTIVE_TTL)
