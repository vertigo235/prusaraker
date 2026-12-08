# Prusaraker

A third-party Prusa Connect extension that presents each local printer as a
Moonraker endpoint for OrcaSlicer. It includes an experimental Python printer
agent that preserves the full `print_host` URL, including the printer path.

It provides:

- Moonraker connection testing and writable `gcodes` storage;
- multipart upload and print start;
- basic printer status objects;
- `lane_data` generated from Connect FFF feeder slots, which OrcaSlicer's
  Moonraker printer agent uses for AMS/tray synchronization.

The extension does not modify OrcaSlicer or the Prusa Connect server binary.

Uploads are accepted into a small per-printer FIFO queue. The response means
that prusaraker accepted the staged file, not that it has landed yet. The queue
serializes transfers, waits for Connect transfer settlement, confirms the
destination before starting the next file, and waits for queued prints to
appear in Connect's job state and settle successfully (`JobFinished`) before
the next queued file starts. xBuddy may report a complete file as read-only
while the printer's print-preview or end-of-print screen has it open; that is a
successful upload. Upload-only jobs complete on the exact-size file, while an
upload-and-print job waits for the file to become writable before starting.
Storage transfers are allowed while a printer is printing; an upload-and-print
job also waits for the current print to finish. Inspect a queue with `GET /{printer}/server/files/queue`.

Uploads never create `[1]` copies. Before a new transfer, PrusaRaker safely
replaces an existing file at the exact destination, but refuses to replace a
file that is actively printing, is already in the native upload queue, or is
already in Simple Queue. A replacement is performed by deleting the old file
before the new transfer; an uncertain deletion is fenced and cannot be blindly
retried. Never delete the destination of a job that has already transferred. The
module checks the submitter's operate/read-storage permissions before accepting
and again before each module-owned transfer or print. An explicit caller cancel is a settled transfer, not a failure: it discards the head,
removes its staged source and unblocks the tail. A failed queue stops for
that printer; the Upload queue tab provides safe Retry and Discard actions for
the blocked head. The same actions are available with
`POST /{printer}/server/files/queue/resume` and
`POST /{printer}/server/files/queue/discard`. Resume is not a retry of an
ambiguous transfer or print; a transferred upload that never reached a safely
confirmed print state remains discard-and-reupload only. Discard removes the staged upload
but does not cancel a print already accepted by the printer. If the discarded
operation is unresolved, its printer fence survives and the tail stays blocked.
Status reports `recovery_required`, even when the queue is empty.

For an unresolved start (including raw `M24`, which returns no command ID), or
a discarded ambiguous operation, inspect the printer and use
`POST /{printer}/server/files/queue/recover` with `{"confirm_idle":true}`.
This is an **operator override**, not cancellation or proof a delayed command
cannot execute: two idle checks are required. Then explicitly resume the blocked
tail. All recovery actions require operate permission.

After a failure, a transferred upload cannot be automatically started from its
saved path: Connect exposes no immutable file identity or content hash. Discard
and re-upload it instead. A previously issued print may only be reconciled by
its command ID, printer, destination (including FAT aliases), and job ID; it is
never reissued. Unrelated printer events cannot release an unresolved start.

The queue is limited to 16 jobs and 4 GiB per printer. Each staged upload request
is limited to 1 GiB (`max_mib: 1024` in `module.yaml`). The internal Connect event
feed is required for settlement. Local stream-open is only best-effort coverage;
the SDK provides no quiet-stream acceptance acknowledgement. Other Connect
clients can still race printer files and commands; this extension cannot lock
them out.

## Build

This checkout is developed beside the Prusa Connect checkout because it uses
that checkout's SDK:

```sh
cd /apps/prusaraker
make test
make release
```

The release directory is `dist/` and currently targets Linux amd64. It
contains the Prusa Connect module and the optional `prusaraker-proxy` fallback.

### Orca filament IDs

`lane_data` can carry an explicit `filament_id` for each lane, so OrcaSlicer's
filament sync uses the configured preset instead of falling back to its generic
type mapping. Set the module's `filament_ids` setting in Prusa Connect
(Extensions → prusaraker, or in the module's `config:` block):

```yaml
config:
  filament_ids:
    PLA: OFkR8E2c
    PETG: PINDX008
```

Keys are Connect material names, normalized to lowercase for matching. Values
are OrcaSlicer filament IDs, kept exactly as written. `lane_data` reports each
mapped material as `{"lane": "...", "material": "...", "filament_id": "..."}`.
Unmapped materials keep the existing behavior and fall back to OrcaSlicer's
generic mapping. Choose the value from the OrcaSlicer preset whose
`filament_id` you want selected (for example `OFkR8E2c` for Prusament PETG, or
`PINDX008` if that is the ID of your installed PETG preset).

## Install

Install the release with the Prusa Connect binary while the server is stopped
(or through the module-install API):

```sh
prusa-connect module add github.com/vertigo235/prusaraker@0.3.11 \
  -from /apps/prusaraker/dist -approve
```

`-approve` grants the module's organization-wide observe/read-storage needs;
operate may still require an explicit per-printer module grant. The API key
used by Orca must also belong to a person allowed to operate that printer and
read storage. By default the module is served under its namespace. The direct
module URL for printer `PRINTER_ID` is:

```text
http://SERVER:PORT/api/v1/modules/com.github.aux.vertigo235.prusaraker/PRINTER_ID
```

The API credential entered in OrcaSlicer must be a Prusa Connect API
credential that can view and operate the printer, read storage, and reach the
module resource.
OrcaSlicer sends it as `X-Api-Key`.

### Python printer agent

The custom OrcaSlicer branch has a Python printer-agent capability. Install
`orca_prusaraker_agent.py` through OrcaSlicer's plugin dialog. It reads the
active printer preset's complete `print_host`, sends the API key as
`X-Api-Key`, polls status and `lane_data`, and emits the normal Orca printer
callbacks. This avoids the built-in Moonraker agent's path stripping.

The Python agent (not the built-in Moonraker agent) is required when
`print_host` must carry the printer path. The preset's `print_host` must be a
full URL of the module URL, with the scheme included:

```text
http://<connect-host>:<port>/api/v1/modules/com.github.aux.vertigo235.prusaraker/<PRINTER_ID>
```

`print_host` values that omit the scheme are treated as `http://host:port`
(`https` when the connection uses TLS). Use the direct module URL only when you
want full control over the path; a bare `host:port` is the right shape for the
Moonraker bridge proxy, which rewrites requests to the printer and owns the
path.

### Access codes

OrcaSlicer's "Bind with Access Code" dialog only accepts alphanumeric codes of
at least eight characters. The slicer does not validate that code — the module
authenticates the API key — so binding with the module's full `pcl_` key can never
be enabled through the dialog. Prusa Raker exposes a per-printer access code
endpoint to work around this:

- `GET /{printer}/server/access_code` returns the bind code (generated on first
  call, persisted in the module's data directory).
- `POST /{printer}/server/access_code/rotate` generates and stores a new code.

The code is generated by the module and displayed through its UI; adding the
same code with a real lifecycle (UI, rotation, storage) is intentionally left
to the module operator to decide whether it should be shared or rotated.

The typical slice of the flow this enables:

1. Generate a code (or rotate one) with the module endpoint above.
2. Put the module's `print_host` into the preset and enter the access code in
   the bind dialog — the dialog accepts alphanumeric codes, so Connect enables.
3. Configure the plugin's `access_key_map` with the code mapped to the real
   API key: `{"access_key_map": {"<code>": "<pcl_realkey>"}}`.
4. The plugin resolves the dialog's stored code through the map and sends the
   real key as `X-Api-Key`. The OrcaSlicer machine simply holds the alphanumeric
   code — the slicer never needs the real credential.

Setup does not require any of this; leaving `access_key_map` empty keeps the
current behavior (the stored credential is the real key).

### Bind flow

The plugin also supports an explicit bind through OrcaSlicer's bind flow. The
bound identity takes precedence over both the preset's `print_host` and any
configured `base_url`. The bind accepts a bare `host:port` (the plugin
defaults to `http://`, `https://` with TLS) or a full URL; the normalized
`host:port` identity is recorded as the machine's `dev_id` while the full
URL is retained for resolution.

- enter a bare `host:port` (e.g. the proxy listener `192.168.1.15:8068`) and
  the agent talks to the proxy, which rewrites requests to the printer — this is
  the simplest bind-mode deployment; or
- enter the full module URL (`http://<host>:<port>/api/v1/modules/.../<GUID>`)
  for the direct module endpoint.

The bind accepts any HTTP(S) URL or bare host[:port]. If the bound device does
not match the selected machine the agent refuses to connect — it fails closed
rather than talking to the previous printer.

The plugin requests network access at registration time only for the origins
it is allowed to talk to: `localhost` / `127.0.0.1`, the active preset's
`print_host` origin (schemeless values are normalized to `http://`), plus any
configured `base_url` / `connect_base_url`. Note HTTP permission grants are
issued once, during plugin discovery, so the bound device's origin is not
granted at registration time — in a bind-only deployment without a preset that
carries the same origin, grant that origin by adding it to the plugin config
(`base_url`) or the preset's `print_host`. Schemeless `print_host` values are
accepted and granted as `http://`. For the local deployment, configure the
preset with a local URL such as:

```text
http://127.0.0.1:8090/api/v1/modules/com.github.aux.vertigo235.prusaraker/PRINTER_ID
```

The Python agent reads optional plugin config values (its `get_config()` JSON):

- `queue_print` — `"auto"` (default), `"on"`, or `"off"`. When uploading with
  "upload and print", the file is landed on the printer and handed to the
  `simple-queue` extension instead of starting immediately. It waits for the
  native upload queue to confirm the file has landed before adding the printer
  path to `simple-queue`.
  - `"off"` — never touch the queue extension; behaves exactly as before
    (direct print start).
  - `"on"` — require the extension. If it is absent, unreachable, or the file
    cannot be added to the queue, the operation fails with an error; nothing
    is started.
  - `"auto"` — try the extension, and fall back to direct print start if it
    is absent or unreachable. Use this when the deployment may not have the
    extension installed.
- `connect_base_url` — the Prusa Connect base URL the queue extension is
  served from (e.g. `http://127.0.0.1:8090`). Required when `queue_print` is
  `"on"`; optional in `"auto"`, where a missing or unreachable extension simply
  falls back to direct printing.
- `queue_printer_id` — the printer's GUID as Prusa Connect names it (the same
  id the direct module URL embeds). Required when `queue_print` is `"on"`; optional in `"auto"`.
- `access_key_map` — a JSON object mapping alphanumeric access codes (from the
  bind dialog) to the real API keys used for the module. The plugin resolves
  the machine's stored credential through this map before connecting and sends
  the mapped key as `X-Api-Key`. Values not present in the map are used as-is.

The queue extension receives the file under `usb/<name>`, which is how files
landed from the upload route are addressed. A rejected upload (e.g. access
denied) never reaches the queue; the upload endpoint still validates and
queues internally. Upload-only sends (`start=false`) never touch the queue.

The deployment's per-printer proxy now performs the same handoff for vanilla
Orca `print=true` requests: it marks the upload for transfer-only handling,
waits for the native upload queue to finish, and adds the landed `usb/<name>`
file to Simple Queue. Use the proxy listener (for example port `8068`) for
this behavior; a direct module URL on core port `8090` retains the legacy
PrusaRaker direct-print behavior. The Python agent is still available for
clients that cannot use the proxy.

Give every printer a distinct hostname or port. Orca identifies devices by host and port, not by the URL path; if the
active preset changes to another path without changing that identity, the
agent fails closed and requires reconnecting instead of risking a print on the
previous printer.

### Moonraker printer-agent bridge fallback

OrcaSlicer's built-in Moonraker printer agent strips URL paths and connects to
only `host:port`. Run the companion proxy with one listener per printer:

```json
{
  "upstream": "http://prusa-connect:8080",
  "listeners": [
    {"address": ":8091", "printer_id": "PRINTER_ID"}
  ]
}
```

In the Docker deployment, use `prusaraker-proxy.example.json` and the sidecar
service in the workspace's `docker-compose.yml`. It publishes the same process
with one listener per printer and rewrites the Moonraker path to the selected
printer. Copy the example to `prusaraker-proxy.local.json`, replace the
placeholder printer IDs, and build/start the stack from the deployment
workspace:

```sh
docker compose up -d --build prusaraker-proxy
```

`make docker-proxy` still builds the image in isolation, and `make build-proxy`
builds a native binary.

Configure OrcaSlicer with `http://SERVER:8091` and the same Prusa Connect API
key. Add another listener and port for each additional printer. The proxy
forwards the `X-Api-Key` unchanged, so Prusa Connect remains responsible for
authentication and authorization. For direct native execution, use
`dist/prusaraker-proxy_linux_amd64 -config prusaraker-proxy.local.json` from
the same host as the server, with upstream set to the server's address.

## OrcaSlicer

Select the **Moonraker** host type and use the proxy URL. The storage root is
`gcodes`; storage/status/AMS operations are supported. The built-in agent's
asynchronous `print=false` plus `SDCARD_PRINT_FILE` flow is not a reliable
print-start contract through Prusa Connect, so use the Python agent for direct
printing. The Moonraker printer agent's filament sync reads:

```text
GET /server/database/item?namespace=lane_data
```

No WebSocket status stream is required for upload or filament synchronization.

## Deliberate limits

This first version exposes only the Moonraker surface OrcaSlicer needs for
storage, status, lane synchronization, and queued uploads. The command route
supports named pause/resume/stop controls and single-line G-code; it does not
emulate arbitrary Moonraker extensions, camera APIs, or a WebSocket monitor
stream. Queue state is in memory and is lost when the module restarts; staged
files are cleaned by the age-based sweep when the module is configured.
