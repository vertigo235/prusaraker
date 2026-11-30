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
prusa-connect module add github.com/vertigo235/prusaraker@0.2.1 \
  -from /apps/prusaraker/dist -approve
```

By default the module is served under its namespace. The direct module URL for
printer `PRINTER_ID` is:

```text
http://SERVER:PORT/api/v1/modules/com.github.aux.vertigo235.prusaraker/PRINTER_ID
```

The API credential entered in OrcaSlicer must be a Prusa Connect API
credential that can view and operate the printer and reach the module resource.
OrcaSlicer sends it as `X-Api-Key`.

### Python printer agent

The custom OrcaSlicer branch has a Python printer-agent capability. Install
`orca_prusaraker_agent.py` through OrcaSlicer's plugin dialog. It reads the
active printer preset's complete `print_host`, sends the API key as
`X-Api-Key`, polls status and `lane_data`, and emits the normal Orca printer
callbacks. This avoids the built-in Moonraker agent's path stripping.

For the local deployment, the plugin requests access to `localhost` and
`127.0.0.1`; configure the preset with a local URL such as:

```text
http://127.0.0.1:8090/api/v1/modules/com.github.aux.vertigo235.prusaraker/PRINTER_ID
```

The Python agent is currently a prototype and needs live Orca testing before
replacing the proxy in production. Give every printer a distinct hostname or
port. Orca identifies devices by host and port, not by the URL path; if the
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

In the Docker deployment, use `prusaraker-proxy.example.json` and the compose
sidecar. It publishes the same process on one loopback host port per printer
and rewrites the Moonraker path to the selected printer. Run `make docker-proxy`
to build the image or `make build-proxy` for a native binary. Copy the example
to `prusaraker-proxy.local.json`, replace the placeholder printer IDs, and start
the sidecar from the deployment workspace:

```sh
docker compose -f docker-compose.yml -f prusaraker-proxy.yml up -d --build prusaraker-proxy
```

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
storage, status, and lane synchronization. The command route supports named
pause/resume/stop controls and single-line G-code; it does not emulate
arbitrary Moonraker extensions, camera APIs, or a WebSocket monitor stream.
