# SSHD Annotator Sync

Independent internal-work ingestion API; no client-platform polling. Deploy as a Render free Python web service from main, or use the included Blueprint.

Build: pip install -r requirements.txt
Start: uvicorn app:app --host 0.0.0.0 --port $PORT
Health: GET /health (process liveness, not database readiness).

Set MONGODB_URI (Atlas connection string), MONGODB_DB (default Slicer_Analytics), ANNOTATOR_TOKENS (JSON object mapping canonical usernames to unique random tokens). Generate each token with python -c "import secrets; print(secrets.token_urlsafe(32))". Never commit credentials. Use a restricted MongoDB account and allow Render outbound IP ranges in Atlas. Give each employee only their own token via private distribution; store it in Tampermonkey isolated storage, not page localStorage. This is a public repository.

POST /api/annotator/sync, Authorization: Bearer TOKEN, Content-Type: application/json
Example body:
```json
{"events":[{"event_id":"e1","batch_id":"b1","task_id":"t1","attempt_id":"client-confirmed-attempt-1","kind":"new","clips":12,"edited_clips":8,"error_clips":0,"rework_seconds":0,"video_seconds":90,"submitted_at":"2026-12-01T09:00:00+05:30"}]}
```
Send at most 100 events and 256 KiB per request. Success response contains success, acknowledged_ids, conflict_ids. Remove ONLY acknowledged IDs from persistent queue, even if success is false. Conflicts require investigation; do not silently overwrite. On HTTP 503, timeout, invalid/non-JSON response, or lost connection, keep all pending events and retry with backoff. On 401/422 retain data and surface configuration/validation errors. Only enqueue confirmed client submissions. Use stable attempt IDs across browsers, not browser-generated IDs for the same attempt. Retries must reuse identical event payloads. Database failures may occur after partial writes; replay is safe. Identity is derived from token, never from request body.

GET /api/annotator/progress?day=2026-12-01 (optional day defaults to IST today), same Authorization header. Returns separate new/rework counts and durations. Do not add local events that have already been acknowledged to remote totals. Pending local records may overlap a remote total if the last acknowledgement was lost: flush before refreshing totals.

Tampermonkey should use GM_xmlhttpRequest with an explicit @connect for the Render hostname; do not send tokens through the client site's HTTP origin. Use a single in-flight request, 90s timeout, 5-minute batching, jittered retries (15s, 30s, 60s, up to 5 minutes), no idle polling. This repository is backend only. Client integration and live Atlas testing are required before rollout.

Collection: annotator_submission_events. Immutable submission records, unique MongoDB _id derived from username/batch/task/attempt, username/day index. No changes to other collections. Data is self-reported by the userscript, not independently verified client records.
