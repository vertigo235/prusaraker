# Upload queue and replace semantics

Status: implemented in the current branch. It includes the in-memory queue,
safe no-copy destination handling, queue status, explicit resume and discard
routes, permission checks, and transfer/job settlement checks; live printer
verification and durable restart recovery remain.

## Goals

Make one module upload flow do two things:

1. Serialize uploads per printer.
2. Never create a numbered copy. Replace an existing destination only before
   transfer, after checking that it is not printing or queued for printing; an
   uncertain deletion is fenced rather than retried.

This is a prusaraker-only change. No core, SDK, OrcaSlicer, or printer changes
are planned.

## Current behavior

The upload route now:

1. checks the caller's operate and read-storage permissions
2. stores the multipart file under the module data directory
3. enqueues it per printer and answers `202 Accepted`
4. checks the destination and, when safe, deletes an existing file before
   transferring the replacement
5. confirms the file size and writable landed state before advancing

The queue also checks the submitter's permissions again before acting as the
module's own service identity. It never uses a request principal after the
HTTP request has returned.

## Scope

The target behavior:

- accepted uploads are processed per printer, one at a time
- the upload response means the job was accepted, not that it landed
- storage transfers may run while the printer is printing
- a complete read-only xBuddy file counts as an uploaded file; upload-and-print
  jobs wait for the preview/end screen to release it before starting
- an existing destination is replaced only when it is not actively printing,
  already in the native upload queue, or already in Simple Queue
- an uncertain replacement is visible, fenced, and is not automatically retried
- files whose transfer was refused are retained

## Replacement plan (extension-only)

### Manifest/module requirements

Add or update module requirements so the module can:

- inspect the destination file
- send and print the file

The manifest requires:

- `core-device.files: "*"`
- `core-device.jobs: "*"`
- `core-device.print: "*"`
- `core-device.send: "*"`
- `core-access.check: "*"`
- `core-bus.subscribe: "*"`

The module requests `observe`, `operate`, `read_storage`, and
`check_absent_people` so background calls run under the module identity while
retaining the original submitter as an authorization subject. The module also
checks its own effective grants before accepting an upload.

### Destination sequence

For each job, at execution time (not enqueue time):

1. Stage and validate the source file.
2. Resolve the destination, `usb/<name>`.
3. Read the USB directory with `device.files`.
4. Match the requested long/display name. A short-name-only collision is
   ambiguous and fails closed.
5. If a file already exists, refuse folders, read-only files, active prints,
   and queued destinations; otherwise delete the old file while the dispatch
   barrier is held.
6. Send with `KeepBoth: false`.
7. Wait for the matching `device.transfer.settled` event and require success.
8. Confirm a non-folder, non-read-only destination with the exact source size.
9. For `print=true`, wait for the resulting Connect job to appear and settle.

Replacement is intentionally limited to the pre-transfer window. If the
file-deletion command has an unknown outcome, the job cannot be resumed
blindly; discard it after inspecting the printer.

### Failure behavior

Do not treat an ambiguous destination as safe:

- missing file => proceed without delete
- existing active/queued file => fail without mutation
- full file listing failed / inconclusive => fail closed
- folder/read-only/alias mismatch => fail with a clear error
- deletion refusal => retain the source and stop the queue
- unknown deletion outcome => retain the source and require discard
- send/print refused or busy => retain the source and stop the queue
- unknown transfer or print outcome => retain the source and require discard

This is deliberately conservative. Automatic replacement must wait for a core
module API that can reserve the transfer before deleting the old file.

## Queue plan

### Data model

First slice: in-memory per-printer FIFO.

Each job should carry:

- job ID
- device ID
- source path inside the module data directory
- destination name
- `print` flag
- request principal, used only for authorization checks
- source size
- status and failure reason
- whether landing was confirmed
- whether a retry must reconcile the printer first

The source file remains in the module data directory until the job is
resolved. Successful jobs remove their staged source after landing; failed
jobs keep it. The age-based sweep runs when the module is configured, not while
jobs are active.

### Upload/enqueue

The upload route should:

1. parse and stage the file
2. assign a stable job ID
3. verify the 16-job and 4 GiB per-printer limits
4. append the job to the printer queue
5. answer immediately, using a 202-style response
6. include enough information in the response to identify the job

A queue-full response must be a clean reject, not a delayed upload.

The route should retain the existing Moonraker-compatible fields such as
`item` and `print_queued` where possible, plus a `queue_id` and queue status.
Do not promise completion before the file is actually sent.

### Worker

The worker for each printer should:

1. take the oldest pending job
2. recheck that the submitter is still authorized
3. switch fleet calls to the module's own granted identity
4. reconcile an already-landed transfer or print before an explicit retry
5. verify the destination is absent
6. send or print the staged file
7. confirm landing, size, and for prints job start
8. mark the job done only after those checks
9. stop the queue cleanly on failure and retain the source
10. move to the next job only after the previous job is safely finished

Do not advance on merely receiving the `devices.Send`/`Print` response: the
file may still be moving. Completion is established by the matching
`device.transfer.settled` event and then a size/landing check. The extension
uses local stream-open as best-effort event-feed coverage (never before Open
succeeds) and fails
in-flight waiters as unknown when that feed is lost; the SDK does not expose a
quiet-stream subscription acknowledgement, so feed coverage is not proof of
host acceptance. Missing settlement is never inferred from file size alone.
Print jobs also wait for Connect job start and settlement, with the jobs API
only as a fallback for a known job ID's terminal state; it does not infer a
missed print-start event. Command correlation must also match the printer and
destination, with same-directory FAT alias matching. Unrelated start/settle
events only update activity; they never clear an unresolved reservation.

### Failure semantics for the queue

Recommended:

- halt the printer queue on failure
- keep the job and its source file
- report the unresolved file to the user
- do not automatically retry the duplicate upload
- do not restart a failed job as a numbered-name keep-both upload

Queue status exposes `recovery_required`. Resume reconciles a transfer or print
by its recorded identity before sending anything. After a failure, a transferred
print upload that has not started is discard-only: a listing or matching size
cannot prove that a reused path still holds the staged upload. Re-upload it;
never delete an already-transferred destination as a resume step.

An explicit caller cancel is already a settled transfer: discard it automatically, remove its source and continue.
Discard drops the head and source, not the unresolved printer-side operation.
An ambiguous discarded operation retains a printer fence and leaves the tail
blocked, including after further discards. Resume, discard, and recovery
serialize their fence decisions through the same per-printer admission lock. An operator must inspect the machine, POST `{"confirm_idle":true}` to
`server/files/queue/recover`, then explicitly resume the tail. Two idle reads
and unchanged generation/activity are required; recovery is an operator override,
not proof that a delayed command cannot execute. Raw M24 and direct starts
without exact command/printer/destination correlation also require this override;
no time/filename polling heuristics release them. Recovery cannot clear a
reserved-but-undispatched or in-flight RPC. All recovery routes require operate.

Queued final idle/file/authorization checks run after acquiring the dispatch
barrier, with event callbacks free to invalidate activity while checks run.
A received resync or disconnect invalidates the coverage epoch immediately,
even while dispatch checks hold that barrier; only coverage restoration waits.
Transfer-waiter registration checks the dispatch epoch under the same tracker
lock as invalidation: a loss before registration rejects the send before it is
marked attempted; a loss after registration interrupts the waiter. Recovery can
still observe retained settlement for an already-issued transfer while offline.
This eliminates checks made stale by a local lock wait, not concurrent revocation
or commands from external clients; atomic host-side authorization/reservations
remain unavailable. Cursors are retained in memory across reconnects; durable
queue records remain deferred.

## End-to-end behavior

With both changes:

1. Orca/Moonraker posts a file through the sidecar.
2. The module accepts it and stores it.
3. The worker picks the oldest queued job.
4. It requires `usb/<name>` to be absent; an existing file blocks safely.
5. It sends with `KeepBoth: false`, even while another print is active.
6. Once the transfer settles and the exact-size file is present, an upload-only
   job closes; an upload-and-print job waits for a writable file and printer
   idle before starting.
7. The next job starts.

## Explicit non-goals

- No core/SDK change.
- No OrcaSlicer change.
- No durable queue in the first slice.
- No cancellation UI.
- No built-in progress/queue display in Orca.
- No durable restart recovery.
- No Orca-side queue UI; the module's small queue tab exposes status and safe recovery actions.

## Risks

1. Existing destination files require a manual delete and queue resume until
   Connect exposes a transfer reservation to modules.
2. Other Connect clients can still race the module's queue; the extension
   serializes only its own routes.
3. A missing transfer event is treated as unknown and blocks the queue rather
   than guessing from a filename or size.
4. Orca has no native awareness of the module-side queue; its visible behavior
   should remain as simple as possible.

## Test checklist

Destination handling:

- file absent -> send succeeds
- file present -> no mutation, clear failure
- folder/read-only/ambiguous path -> no mutation, clear failure
- send failure/busy -> retain source and stop
- source retention/deletion correctness on both paths
- short-name collision -> no mutation
- unknown transfer/print outcome -> no retry
- permission revoked before worker execution -> no printer mutation

Queue:

- accepted upload returns immediately
- queue is FIFO per printer, not global
- only one transfer in flight per printer
- next job is not started merely because `Send` returned
- print jobs wait for Connect job state and require `JobFinished`
- failure halts the printer queue
- resume never starts a previously transferred file from an unverifiable saved path
- discard preserves later jobs and retains the fence for ambiguous operations
- unrelated start/settle events cannot clear an unresolved start
- mismatching printer/destination events cannot satisfy print-start correlation
- revocation or active-job events during final admission checks prevent dispatch
- source remains after a failed job
- overfull job/byte limits are rejected cleanly

## Phase order

Completed in this branch:

1. Safe no-copy destination handling.
2. The in-memory per-printer queue.
3. Permission-aware recovery and transfer/job settlement confirmation.

Remaining:

4. Live xBuddy/Klipper verification.
5. Durable queue records and restart recovery.
