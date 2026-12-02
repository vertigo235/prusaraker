# Living design: queue visibility in Prusa Connect

Status: living document. Updated as the work lands; stale sections are
marked. The goal statement lives in `docs/queue-ui-goal.md`.

## Problem

The per-printer upload queue lives entirely in the Orca agent and the
module routes. A failed or blocked upload is only discoverable by calling
the HTTP routes directly, so operators cannot see what is pending, what
failed, or why without touching the API.

## Design

- Module `ui/` bundle (Svelte + Vite, `@prusa/connect-ui`), built into
  `ui/dist/`, manifest `ui:` block. Same shape as simple-queue.
- Contributes **device-tab** (`/printers/<id>/<namespace>.queue`) and
  **device-card** line.
- Data source: `GET /{printer}/server/files/queue` (polling, ~5 s).
  This route is read-only and performs no access check, so no new grants.
- Read-only UI. Resume/discard/recover deliberately not in this pass.
- The queue is in-memory: after a Connect restart the tab shows empty.
  Never claimed to persist.

## Decisions

- Read-only tab (not a fleet page): queue is per-printer; adding a page
  would duplicate the tab and add routes.
- device_card line as a secondary glance: listing-level visibility.
- Polling over events: no module-side event stream to the tab; `/queue`
  is cheap and the tab refreshes on focus.
- No Go changes: the routes already return jobs + blocked +
  recovery_required.

## State machine

`queued -> processing -> (failed | landed -> (printed | idle))`.
Blocked head retains `blocked: true` and `recovery_required: true`;
the tab shows both states and leaves recovery to the operator.

## Known limits

- In-memory: restart loses the queue.
- Polling latency: up to one poll interval behind reality.
- A failed job's error text may reference internal context (e.g.
  `inspect usb/<path> before sending`); shown verbatim to avoid
  misrepresenting it.

## Open questions / deferred

- Action buttons (resume/discard/recover): deferred, see goal.
- Durable restart recovery: deferred (not in this goal).
- Fleet-wide queue page: deferred.

## Log

- 2026-12-01: created as part of queue visibility goal.
