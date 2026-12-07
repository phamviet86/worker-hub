"""Shared SQLite state and process liveness."""

import fcntl
import json
import sqlite3
import time
from hashlib import sha256
from uuid import uuid4

BUSY = "('queued', 'running')"
STOPPED = "the server stopped before the job finished"
TIMING = "started_at, last_runtime_event_at"
SCHEMA = """
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY, owner TEXT NOT NULL, name TEXT NOT NULL, project TEXT NOT NULL,
    folder TEXT NOT NULL, runtime TEXT NOT NULL, model TEXT, effort TEXT, vendor_id TEXT,
    archived INTEGER NOT NULL DEFAULT 0, last_activity REAL NOT NULL, UNIQUE(owner, name)
);
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY, session TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    runner TEXT NOT NULL, text TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'queued',
    result TEXT, error TEXT, questions TEXT NOT NULL DEFAULT '[]',
    started_at REAL, last_runtime_event_at REAL
);
CREATE INDEX IF NOT EXISTS jobs_session ON jobs(session);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, job TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_job ON events(job);
"""


class Store:
    def __init__(self, home, owner):
        home.mkdir(parents=True, exist_ok=True)
        self.home, self.owner, self.runner = home, owner, uuid4().hex
        self.db = sqlite3.connect(home / "hub.db", isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript(SCHEMA)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute("DROP TABLE IF EXISTS controls")
            columns = {row["name"] for row in self.rows("PRAGMA table_info(jobs)")}
            for column in TIMING.split(", "):
                if column not in columns:
                    self.db.execute(f"ALTER TABLE jobs ADD COLUMN {column} REAL")

    def lock(self, kind, key, mode=fcntl.LOCK_EX, blocking=False):
        # Keep lock files in place so every process locks the same inode.
        lock = (self.home / f"{kind}-{sha256(key.encode()).hexdigest()}.lock").open("a")
        try:
            fcntl.flock(lock, mode if blocking else mode | fcntl.LOCK_NB)
        except BlockingIOError:
            lock.close()
            return None
        except OSError:
            lock.close()
            raise
        return lock

    def active(self, owner):
        if lock := self.lock("owner", owner):
            lock.close()
            return False
        return True

    def recover(self):
        for row in self.rows(f"SELECT DISTINCT runner FROM jobs WHERE state IN {BUSY} AND runner != ?", self.runner):
            if lock := self.lock("runner", row["runner"]):
                with lock:
                    self.fail_runner(row["runner"])

    def fail_runner(self, runner):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute(f"UPDATE sessions SET last_activity=? WHERE id IN "
                            f"(SELECT session FROM jobs WHERE runner=? AND state IN {BUSY})", (time.time(), runner))
            self.db.execute(f"UPDATE jobs SET state='failed', error=? WHERE runner=? AND state IN {BUSY}",
                            (STOPPED, runner))

    def rows(self, sql, *args):
        return [dict(row) for row in self.db.execute(sql, args)]

    def one(self, sql, *args):
        row = self.db.execute(sql, args).fetchone()
        return dict(row) if row is not None else None

    def session(self, ref):
        return self.one("SELECT * FROM sessions WHERE id=?", ref) or self.one(
            "SELECT * FROM sessions WHERE owner=? AND name=?", self.owner, ref)

    def job(self, jid):
        row = self.one(f"SELECT id,session,text,state,result,error,questions,{TIMING} FROM jobs WHERE id=?", jid)
        if row:
            row["questions"] = json.loads(row["questions"])
            if row["state"] in {"queued", "running"}:
                self.event_age(row)
                row["latest_message"] = self.last_message(job=jid)
            else:
                del row["started_at"], row["last_runtime_event_at"]
        return row

    @staticmethod
    def event_age(row):
        last = row.pop("last_runtime_event_at")
        row["seconds_since_last_event"] = max(0, time.time() - last) if last is not None else None

    def unfinished(self, sid):
        rows = self.rows(f"SELECT id,state,{TIMING} FROM jobs WHERE session=? AND state IN {BUSY} ORDER BY rowid", sid)
        for row in rows:
            self.event_age(row)
        return rows

    def last_message(self, *, session=None, job=None):
        column = "e.job" if job is not None else "j.session"
        row = self.one(f"""
            SELECT json_extract(e.data, '$.text') AS text FROM events e JOIN jobs j ON j.id=e.job
            WHERE {column}=? AND json_extract(e.data, '$.kind') IN ('user_message','agent_message')
            ORDER BY e.id DESC LIMIT 1
            """, job if job is not None else session)
        return row["text"] if row else None

    def enqueue(self, sid, text, new=None, *, takeover=False):
        jid = uuid4().hex
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if new:
                self.db.execute("INSERT INTO sessions VALUES (?,?,?,?,?,?,?,?,NULL,0,?)",
                                (sid, self.owner, *new, time.time()))
            elif takeover:
                self.db.execute("UPDATE sessions SET owner=? WHERE id=?", (self.owner, sid))
            self.touch(sid)
            self.db.execute("INSERT INTO jobs(id,session,runner,text) VALUES (?,?,?,?)", (jid, sid, self.runner, text))
            self.event(jid, {"kind": "user_message", "text": text})
        return jid

    def touch(self, sid):
        self.db.execute("UPDATE sessions SET last_activity=? WHERE id=?", (time.time(), sid))

    def start(self, jid):
        return self.db.execute("UPDATE jobs SET state='running',started_at=? WHERE id=? AND state='queued'",
                               (time.time(), jid)).rowcount

    def finish(self, jid, sid, state, result=None, error=None, questions=()):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.touch(sid)
            self.db.execute("UPDATE jobs SET state=?,result=?,error=?,questions=? WHERE id=?",
                            (state, result, error, json.dumps(questions), jid))

    def event(self, jid, event):
        self.db.execute("INSERT INTO events(job,data) VALUES (?,?)", (jid, json.dumps({"time": time.time(), **event})))

    def runtime_event(self, jid, event):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute("UPDATE jobs SET last_runtime_event_at=? WHERE id=?", (time.time(), jid))
            if event is not None:
                self.event(jid, event)

    def record_reply(self, jid, text):
        if text and not self.one("SELECT id FROM events WHERE job=? AND json_extract(data, '$.text')=? "
                                 "AND json_extract(data, '$.kind')='agent_message'", jid, text):
            self.event(jid, {"kind": "agent_message", "text": text, "phase": "final_answer"})

    def transcript(self, sid, since, limit, job):
        order = "DESC" if since is None else "ASC"
        rows = self.rows(f"""
            SELECT e.id,e.job,e.data FROM events e JOIN jobs j ON j.id=e.job
            WHERE j.session=? AND e.id>? AND (? IS NULL OR e.job=?) ORDER BY e.id {order} LIMIT ?
            """, sid, since or 0, job, job, limit + 1)
        events = [{**json.loads(row["data"]), "id": row["id"], "job": row["job"]} for row in rows[:limit]]
        events.sort(key=lambda event: event["id"])
        return {"events": events, "next": events[-1]["id"] if events else since, "more": len(rows) > limit}
