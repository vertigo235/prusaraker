# Prusaraker

A third-party Prusa Connect extension that presents each local printer as a
Moonraker endpoint for stock OrcaSlicer.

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

The release directory is `dist/` and currently targets Linux amd64.

## Install

Install the release with the Prusa Connect binary while the server is stopped
(or through the module-install API):

```sh
prusa-connect module add github.com/vertigo235/prusaraker@0.1.0 \
  -from /apps/prusaraker/dist -approve
```

By default the module is served under its namespace. The OrcaSlicer Moonraker
host URL for printer `PRINTER_ID` is then:

```text
http://SERVER:PORT/api/v1/modules/com.github.aux.vertigo235.prusaraker/PRINTER_ID
```

For a shorter URL, set the installed sink's `service.mount` to `/prusaraker`
through the resource API. Then use:

```text
http://SERVER:PORT/prusaraker/PRINTER_ID
```

The API credential entered in OrcaSlicer must be a Prusa Connect API
credential that can view and operate the printer and reach the module resource.
OrcaSlicer sends it as `X-Api-Key`.

## OrcaSlicer

Select the **Moonraker** host type and use the URL above. The storage root is
`gcodes`; OrcaSlicer uploads with `print=true` when sending a print. Filament
sync reads:

```text
GET /server/database/item?namespace=lane_data
```

No WebSocket status stream is required for upload or filament synchronization.

## Deliberate limits

This first version exposes only the Moonraker surface OrcaSlicer needs for
printing and lane synchronization. It does not emulate arbitrary Moonraker
extensions, g-code scripting, camera APIs, or a WebSocket monitor stream.
