# Flux Capturer

Flux Capturer is the transport/capture layer used by KTY Labs applications to decouple serial/TCP I/O from the UI process. This repository contains the host process and the .NET client library.

## Projects

- `FluxCapturer` — background host that owns transports and publishes captured data.
- `FluxCapturer.Client` — .NET client library used by applications to start/connect to the host, open serial or TCP transports, transmit data, and receive captured data.

## Build

Requirements: .NET 8 SDK on Windows.

```text
dotnet build FluxCapturer.sln -c Release
```

## Run

Normal KTY application-managed host mode:

```text
FluxCapturer.exe
```

Standalone/open-source host mode (does not require Serial Flux or CAN Coyote X7 to remain running):

```text
FluxCapturer.exe --standalone
```

Legacy direct serial capture mode:

```text
FluxCapturer.exe COM5 115200
```

## Use from another .NET application

Reference `FluxCapturer.Client`. The current public client surfaces are `FluxCapturerProcessManager`, `FluxCapturerClient`, and `FluxTransportSession`.

`FluxTransportSession` supports serial and TCP transport sessions and exposes received bytes through `DataReceived`.

## Relationship to Serial Flux

Flux Capturer is a separate project/repository. Serial Flux can reference a sibling clone during development and bundle the resulting Flux Capturer host/client binaries in its own installer. End users do not need a separate Flux Capturer installer to run Serial Flux.

## Protocol

See `docs/PROTOCOL.md` for the framing behavior implemented by the current source. Flux Capturer deliberately transports complete STM32 frames without interpreting application-level CAN command IDs.

## License

MIT. See `LICENSE`.

## Version management

Run `VersionManager.bat` (Python 3 with Tkinter required). The editor uses a version-history sidebar, editable version, release title and release message, and New, Save, Delete and Close buttons. The editor opens on the current saved release. New prepares the next patch version and clears the release fields; Save selects the saved release and updates both projects in `Versions.props` for a new or current release. Unsaved changes prompt for confirmation before switching releases, creating a new draft, deleting or closing. Editing an older release leaves the current version unchanged. Deleting the current release promotes the highest remaining version after confirmation. History is stored under `ProjectExtensions` to keep the MSBuild file valid. Rebuild both projects afterward. No version is incremented automatically.

Query the installed executable with `FluxCapturer.exe --version` (works even when a host is already running). Query the actual running normal/standalone host with `await FluxTransportSession.GetHostVersionAsync()` from the client library. The query uses a separate pipe connection and does not open a serial or TCP transport. Older hosts do not support the request; handle exceptions. Legacy direct serial capture mode does not expose the transport pipe.

## High-throughput diagnostics

FC diagnostic logging is disabled by default in `FluxCapturer.ini`; optional diagnostic queues are bounded and may omit diagnostic entries under load. This does not disable application communication logging. The client dispatches received bytes in order on a separate worker from the pipe reader. If its 4096-frame queue fills, it faults the connection rather than silently dropping frames. `ReceiveQueueDepth` exposes the pending frame count. Rebuild and deploy the host and client together; replace any older INI that enables debug logging.
