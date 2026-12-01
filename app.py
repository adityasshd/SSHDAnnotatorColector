import os
import json
import hashlib
import secrets
from datetime import datetime, timezone, timedelta, date
from typing import Literal
from fastapi import FastAPI, Depends, HTTPException, Header, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, ConfigDict, AwareDatetime
from pymongo import MongoClient, UpdateOne
from pymongo.errors import PyMongoError
from contextlib import asynccontextmanager
from pymongo.write_concern import WriteConcern

IST = timezone(timedelta(hours=5, minutes=30))
@asynccontextmanager
async def lifespan(app):
    tokens = json.loads(os.environ["ANNOTATOR_TOKENS"])
    if not isinstance(tokens, dict) or not tokens or any(not isinstance(k,str) or not k.strip() or len(k)>100 or not isinstance(v,str) or len(v)<24 for k,v in tokens.items()) or len(set(tokens.values())) != len(tokens):
        raise RuntimeError("Configure unique per-user tokens of at least 24 characters")
    app.state.tokens = {hashlib.sha256(v.encode()).digest(): k for k,v in tokens.items()}
    client = MongoClient(os.environ["MONGODB_URI"], maxPoolSize=5, minPoolSize=0, serverSelectionTimeoutMS=8000, connectTimeoutMS=8000, socketTimeoutMS=15000, retryWrites=True)
    app.state.client = client
    database = client[os.getenv("MONGODB_DB","Slicer_Analytics")]
    write_concern = WriteConcern(w="majority", wtimeout=10000)
    app.state.events = database["annotator_submission_events"].with_options(write_concern=write_concern)
    app.state.clip_edits = database["annotator_clip_edits"].with_options(write_concern=write_concern)
    app.state.index_ready = False
    try:
        yield
    finally:
        client.close()

app = FastAPI(title="SSHD Annotator Sync", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

@app.middleware("http")
async def limit_body(request: Request, call_next):
    if request.method == "POST":
        length = request.headers.get("content-length")
        if length is None or not length.isdigit():
            return JSONResponse(status_code=411, content={"success":False,"detail":"Content-Length required"})
        if int(length)>262144:
            return JSONResponse(status_code=413, content={"success":False,"detail":"Payload too large"})
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-store"
    return response

def identity(request: Request, authorization: str = Header(default="")):
    if not authorization.startswith("Bearer ") or len(authorization)>512:
        raise HTTPException(401,"Invalid token")
    digest = hashlib.sha256(authorization[7:].encode()).digest()
    for expected, username in request.app.state.tokens.items():
        if secrets.compare_digest(digest, expected):
            return username
    raise HTTPException(401,"Invalid token")

class Event(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    event_id: str = Field(min_length=1,max_length=150)
    batch_id: str = Field(min_length=1,max_length=200)
    task_id: str = Field(min_length=1,max_length=250)
    attempt_id: str = Field(min_length=1,max_length=150)
    kind: Literal["new","rework","unknown"]
    clips: int = Field(ge=0,le=10000,strict=True)
    edited_clips: int = Field(default=0,ge=0,le=10000,strict=True)
    error_clips: int = Field(default=0,ge=0,le=10000,strict=True)
    rework_seconds: float | None = Field(default=None,ge=0,le=604800)
    video_seconds: float | None = Field(default=None,ge=0,le=604800)
    submitted_at: AwareDatetime

class Batch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    events: list[Event] = Field(min_length=1,max_length=100)


class ClipEdit(BaseModel):
    model_config = ConfigDict(extra="forbid")
    clip_key: str = Field(min_length=4, max_length=207, pattern=r"^(id:.+|number:[0-9]+)$")
    caption_hash: str = Field(pattern=r"^[0-9a-f]{16}$")
    edited: bool = Field(default=False, strict=True)


class ClipEditBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_key: str = Field(min_length=6, max_length=259, pattern=r"^(assigned:[\w-]+_task_[0-9]+|task:.+)$")
    clips: list[ClipEdit] = Field(min_length=1, max_length=100)


@app.post("/api/annotator/clip-edits")
def clip_edits(batch: ClipEditBatch, request: Request, username: str = Depends(identity)):
    collection = request.app.state.clip_edits
    observations = {}
    writes = []
    for clip in batch.clips:
        if clip.clip_key in observations:
            raise HTTPException(422, "Repeated clip key")
        key = [username, batch.task_key, clip.clip_key, clip.caption_hash]
        mark_id = hashlib.sha256(json.dumps(key, separators=(",", ":")).encode()).hexdigest()
        observations[clip.clip_key] = mark_id
        if clip.edited:
            mark = {
                "username": username,
                "task_key": batch.task_key,
                "clip_key": clip.clip_key,
                "caption_hash": clip.caption_hash,
                "recorded_at": datetime.now(timezone.utc),
            }
            writes.append(UpdateOne({"_id": mark_id}, {"$setOnInsert": mark}, upsert=True))
    try:
        if writes:
            collection.bulk_write(writes, ordered=False)
        found = {
            mark["_id"]
            for mark in collection.find({"_id": {"$in": list(observations.values())}}, {"_id": 1})
        }
    except PyMongoError:
        raise HTTPException(503, "Database temporarily unavailable; retry")
    return {
        "success": True,
        "username": username,
        "task_key": batch.task_key,
        "edited_clip_keys": [clip_key for clip_key, mark_id in observations.items() if mark_id in found],
    }


@app.get("/")
@app.get("/health")
def health():
    return {"success":True,"service":"annotator-sync"}

@app.post("/api/annotator/sync")
def sync(batch: Batch, request: Request, username: str = Depends(identity)):
    collection = request.app.state.events
    docs = []
    seen = set()
    for e in batch.events:
        if e.event_id in seen or e.edited_clips>e.clips or e.error_clips>e.clips or e.submitted_at > datetime.now(timezone.utc)+timedelta(minutes=10):
            raise HTTPException(422,"Invalid event counts, timestamp or repeated event ID")
        seen.add(e.event_id)
        doc = e.model_dump()
        doc["submitted_at"] = e.submitted_at.astimezone(timezone.utc)
        doc["day"] = e.submitted_at.astimezone(IST).date().isoformat()
        doc["username"] = username
        doc["_id"] = hashlib.sha256(json.dumps([username,e.batch_id,e.task_id,e.attempt_id],separators=(",",":")).encode()).hexdigest()
        doc["payload_hash"] = hashlib.sha256(json.dumps({k:v for k,v in doc.items() if k!="event_id"},sort_keys=True,default=str).encode()).hexdigest()
        doc["received_at"] = datetime.now(timezone.utc)
        docs.append(doc)
    try:
        if not request.app.state.index_ready:
            collection.create_index([("username",1),("day",1)],name="user_day")
            request.app.state.index_ready = True
        collection.bulk_write([UpdateOne({"_id":d["_id"]},{"$setOnInsert":{k:v for k,v in d.items() if k!="_id"}},upsert=True) for d in docs],ordered=False)
        stored = {d["_id"]:d["payload_hash"] for d in collection.find({"_id":{"$in":[d["_id"] for d in docs]}},{"payload_hash":1})}
    except PyMongoError:
        raise HTTPException(503,"Database temporarily unavailable; retry")
    ack = [d["event_id"] for d in docs if stored.get(d["_id"])==d["payload_hash"]]
    rejected = [d["event_id"] for d in docs if d["event_id"] not in ack]
    return {"success":not rejected,"acknowledged_ids":ack,"conflict_ids":rejected}

@app.get("/api/annotator/progress")
def progress(request: Request, day: date | None = None, username: str = Depends(identity)):
    day = day or datetime.now(IST).date()
    try:
        rows = list(request.app.state.events.aggregate([
            {"$match":{"username":username,"day":day.isoformat()}},
            {"$group":{"_id":"$kind","tasks":{"$sum":1},"unknown_rework_duration":{"$sum":{"$cond":[{"$eq":["$rework_seconds",None]},1,0]}},"unknown_video_duration":{"$sum":{"$cond":[{"$eq":["$video_seconds",None]},1,0]}},**{k:{"$sum":"$"+k} for k in ("clips","edited_clips","error_clips","rework_seconds","video_seconds")}}}
        ]))
    except PyMongoError:
        raise HTTPException(503,"Database temporarily unavailable; retry")
    totals = {kind:{k:0 for k in ("tasks","clips","edited_clips","error_clips","rework_seconds","video_seconds")} for kind in ("new","rework","unknown")}
    for row in rows:
        totals[row.pop("_id")] = row
    return {"success":True,"username":username,"day":day.isoformat(),"totals":totals}

