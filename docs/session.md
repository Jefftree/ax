# Sessions

For ordinary Tasks, `spec.sessionId` associates tasks that belong to one conversation or one multi-turn piece of work. Your agent manages the conversation history. The preview [AgentService](manifests.md#agentservice-sessions) separately manages a Task and persists the event log for each session created through its API.

## The session ID

Set `spec.sessionId` on every task that continues the same conversation:

```yaml
apiVersion: ax.io/v1alpha1
kind: Task
metadata:
  name: fix-bug-turn-2
spec:
  sessionId: "session-42"   # optional; defaults to metadata.uid on creation
  goal:
    text: "Now add a unit test for the fix."
```

When a task leaves it empty, `CreateTask` sets it to the task's server-assigned `metadata.uid`, so every task has a session ID and a first turn can start a session without picking a name. A later turn reuses that ID by copying it from `ax describe task`. Like the rest of the spec, the session ID cannot change once the task is created.

AX does not check that tasks sharing a session ID are related, ordered, or in the same atespace. It is a correlation ID, and its meaning belongs to your agent.

### Filtering tasks by session ID

`AX.ListTasks` accepts `session_id` to filter to tasks whose `spec.session_id` equals that value, combined with `atespace` (`""` or `*` searches all atespaces). The field is unvalidated so tasks carrying legacy arbitrary session IDs remain filterable. `ListTasks` page tokens are bound to both `atespace` and `session_id`.

Matching is by name, so recreating a `Session` with the same name in the same atespace matches prior tasks carrying that `session_id`. Older `ax-server` binaries ignore `session_id` and return all matching tasks regardless of session, so callers acting on results (especially deletes) should verify `spec.session_id` on each returned task.

## How the session ID is passed around

The session ID travels with the task wherever the task goes:

| Where | What you see |
|---|---|
| `ax describe task <name>` | A `Session ID:` line |
| The task pushed to the runner, `AX_TASK_YAML`, and `$AX_METADATA_URL/metadata/v1alpha1/ax/task` | `spec.sessionId` in the task YAML |
| The environment of the task's command or launcher | `AX_SESSION_ID`, holding the ID itself |

The runner always sets `AX_SESSION_ID` in the command's environment, so an agent reads the ID directly instead of opening a file. Launchers that read the former `AX_SESSION_FILE` must switch to `AX_SESSION_ID`; the runner no longer writes a session file.

## SessionService

`SessionService` in [session.proto](../pkg/apis/v1alpha1/session.proto) provides a standalone gRPC API for storing durable, create-only sessions and append-only `SessionEvent` logs. It is served by `ax-server` alongside `AX` and the preview `AgentService`.

`Session` uses the standard `ax.io/v1alpha1` YAML manifest envelope (`apiVersion`, `kind`, `metadata`, `spec`, `status`) with YAML codec support in [types.go](../pkg/apis/v1alpha1/types.go). `cmd/ax` CLI commands for `Session` are deferred to a follow-up change.

```yaml
apiVersion: ax.io/v1alpha1
kind: Session
metadata:
  name: diagnose-1
  atespace: default
spec:
  displayName: "Diagnose build failure"
  expireTime: "2027-01-15T12:00:00Z"
```

Omit `status` on input; the server sets `status.lastSeq` (serialized as a quoted string such as `"5"` in YAML and JSON because it is a protobuf `int64`).

### RPCs and lifecycle

- **`CreateSession`** creates a session named by `metadata.name` (a lowercase RFC 1123 label, at most 63 characters). Empty `metadata.atespace` defaults to `default`, and `api_version` and `kind` are set to `ax.io/v1alpha1` and `Session`. Server-assigned fields (`metadata.uid`, `metadata.owner`, `metadata.create_time`, `metadata.update_time`, `metadata.delete_time`, and `status`) are ignored and cleared. Active duplicates fail with `AlreadyExists`. An expired session that has not been reaped yet is replaced atomically with a fresh `metadata.uid`; that `CreateSession` RPC pays the cost of cascade-deleting the expired session's events. Fails with `Unavailable` if acquiring the per-session write lock times out.
- **`GetSession`** fetches a session by `atespace` (default `default`) and `name`, returning `NotFound` when missing or expired.
- **`ListSessions`** returns active sessions. Leave `atespace` empty or set it to `*` to list across all atespaces.
- **`DeleteSession`** deletes the session and all of its events immediately without stopping or modifying running Tasks. Missing or already expired sessions fail with `NotFound`. Fails with `Unavailable` if acquiring the per-session write lock times out.
- **`AppendEvent`** appends one immutable `SessionEvent` and assigns a gapless, strictly monotonic `seq` starting at 1, a `uid`, and a UTC `create_time` at microsecond precision. `create_time` is not guaranteed to be monotonic across events, so `seq` defines order.
  - Set `expected_session_uid` to guard against appending into a recreated session; a mismatch fails with `FailedPrecondition`.
  - Set `expected_seq` (0 for an empty session) for optimistic concurrency; a mismatch fails with `Aborted`.
  - Set `event.idempotency_key` (scoped to `metadata.uid`) to deduplicate retries. Replaying with identical caller fields returns the existing event and ignores `expected_seq`. Reusing a key with different caller fields fails with `InvalidArgument`.
  - If acquiring the per-session write lock times out, the call fails with `Unavailable`.
- **`ListEvents`** returns events in ascending `seq` order with `seq > after_seq`. Pass `types` for an exact-match OR filter on `SessionEvent.type` (empty returns all types). Missing or expired sessions fail with `NotFound`.

### Expiration and pagination

- **TTL (`spec.expire_time`):** Optional UTC timestamp truncated to microsecond precision. Setting `spec.expire_time <= now` on `CreateSession` fails with `InvalidArgument`. Once `spec.expire_time <= now`, the session is treated as absent and reaped asynchronously with its events.
- **Pagination:** `ListSessions` and `ListEvents` default `page_size` to 50, coerce values above 1000 to 1000, and reject negative values with `InvalidArgument`. Both may return short pages when hitting the 3 MiB wire-size budget, while always returning at least 1 item when matches exist.
- **Page tokens:** `ListSessions` tokens are bound to `atespace`. `ListEvents` tokens are bound to `atespace` (after defaulting empty to `default`), `session_name`, the session `metadata.uid`, `after_seq`, and the sorted, deduplicated `types` filter. A `metadata.uid` mismatch fails with `FailedPrecondition`. Malformed tokens or other mismatches fail with `InvalidArgument`.

### Limits

| Field | Limit |
|---|---|
| `Session.spec.display_name` | 256 UTF-8 bytes |
| `Session.metadata.labels` | 16,384 bytes combined (keys and values) |
| `SessionEvent.author`, `type`, `idempotency_key` | 256 UTF-8 bytes each |
| `SessionEvent.blob_ref` | 2,048 UTF-8 bytes |
| `SessionEvent.payload` | 262,144 compacted JSON bytes (256 KiB), max nesting depth 100 |
| `AppendEventRequest.expected_session_uid`, `ListEventsRequest.expected_session_uid` | 128 UTF-8 bytes |
| `ListEventsRequest.types` | 32 entries, each 1 to 256 UTF-8 bytes |

Caller-supplied string fields outside `payload` must not contain NUL bytes.

### Security and operational notes

- **No caller authentication yet:** `metadata.owner` is cleared until caller authentication exists. Any caller able to reach `ax-server` can list, read, and write sessions across all atespaces. The default `NetworkPolicy` in [deploy/ax-server.yaml](../deploy/ax-server.yaml) blocks sandbox worker pods and the egress gateway, not other in-cluster clients, and requires a CNI that enforces `NetworkPolicy`.
- **Unverified event claims:** `author` and `task_name` are caller-supplied claims. AX does not authenticate `author` or verify that `task_name` exists.
- **Opaque blob references:** AX stores `blob_ref` as-is and never fetches it.
- **Payload numeric precision:** `payload` is a `google.protobuf.Struct`, so numbers are stored as IEEE-754 doubles. Send integers outside `-(2^53)` to `2^53` as strings to avoid precision loss.
- **Payload and page limits:** Compacted JSON payloads are capped at 256 KiB (262,144 bytes) with nesting depth at most 100. `ListSessions` and `ListEvents` enforce a 3 MiB response page budget, so pages may be short while always returning at least 1 item when matches exist.
- **No event count or storage cap:** AX enforces no limit on total event count or total storage per session.
- **Expired session replacement:** Creating a session over an expired-but-unreaped session pays its cascade delete inside the `CreateSession` RPC.
- **Migrating large `tasks` tables:** Run `ax-server migrate` before starting a new `ax-server` version on a database with a large existing `tasks` table. Adding the `tasks` session index blocks task writes while it builds, and startup enforces a 1-minute migration timeout.
- **Rollback:** Older `ax-server` binaries do not reap expired sessions, so expired rows remain stored until you roll forward again.
