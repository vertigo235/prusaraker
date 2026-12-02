# Goal: queue visibility in Prusa Connect

Status: in progress.

## Outcome

The per-printer upload queue is visible inside Prusa Connect, without
touching the Orca agent or port.

- A **Queue tab on each printer** (`/printers/<id>/<namespace>.queue`) shows
  that printer's queue: queued / processing / failed jobs, each with its
  error message, plus the blocked state and `recovery_required` flag for an
  unresolved printer operation.
- A **device-card line** on each printer in the listing shows a quick
  state: waiting count, processing, blocked/failed, or empty.
- Read-only. No resume/discard/recover buttons in this pass.

## Constraints

- No core, SDK, or OrcaSlicer changes.
- No Go changes: the queue routes already exist; the UI calls them.
- In-memory queue stays in-memory. A Connect restart drops the backlog;
  the tab shows the empty state, never implies otherwise.
- The tab is read-only and needs only the `device:<id>` mount; no extra
  permission grants beyond the module's existing observe/operate/read_storage.

## Acceptance

- `ui/` bundle builds; host serves it under the module namespace.
- Queue tab renders for each printer and updates by polling; empty, queued,
  processing, failed, blocked and recovery_required states render clearly.
- device_card line renders for each printer.
- `make release` produces a release with the bundle included; install and
  serve the release; verified live against at least one printer.
- `go test ./...`, `go vet ./...`, and the UI build/lint remain green.

## Review gate

Before this is marked complete: an independent review agent inspects the
built UI and the release packaging (bundle included, manifest `ui:` block,
served by the host, states render). Any concern it raises is addressed and
re-reviewed. The gate is not passed by this agent alone.

## Explicitly out of scope

- Resume/discard/recover buttons from the tab.
- Durable queue restart recovery.
- A fleet-wide queue page.
