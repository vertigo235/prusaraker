# Prusaraker

A third-party Prusa Connect extension that presents each local printer as a
Moonraker endpoint for OrcaSlicer. The companion proxy gives each printer a
stable host:port address, which is required by OrcaSlicer's Moonraker printer
agent.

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
contains both the Prusa Connect module and `prusaraker-proxy`.

## Install

Install the release with the Prusa Connect binary while the server is stopped
(or through the module-install API):

```sh
prusa-connect module add github.com/vertigo235/prusaraker@0.1.0 \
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

### Moonraker printer-agent bridge

OrcaSlicer's Moonraker printer agent strips URL paths and connects to only
`host:port`. Run the companion proxy with one listener per printer:

```json
{
  "upstream": "http://127.0.0.1:8090",
  "listeners": [
    {"address": ":8091", "printer_id": "PRINTER_ID"}
  ]
}
```

Save this as `/apps/prusa-connect-local/prusaraker-proxy.json` and run:

```sh
/apps/prusaraker/dist/prusaraker-proxy_linux_amd64 \
  -config /apps/prusa-connect-local/prusaraker-proxy.json
```

Configure OrcaSlicer with `http://SERVER:8091` and the same Prusa Connect API
key. Add another listener and port for each additional printer. The proxy
forwards the `X-Api-Key` unchanged, so Prusa Connect remains responsible for
authentication and authorization.

## OrcaSlicer

Select the **Moonraker** host type and use the proxy URL. The storage root is
`gcodes`; OrcaSlicer uploads with `print=true` when sending a print. The
Moonraker printer agent's filament sync reads:

```text
GET /server/database/item?namespace=lane_data
```

No WebSocket status stream is required for upload or filament synchronization.

## Deliberate limits

This first version exposes only the Moonraker surface OrcaSlicer needs for
printing and lane synchronization. It does not emulate arbitrary Moonraker
extensions, g-code scripting, camera APIs, or a WebSocket monitor stream.
