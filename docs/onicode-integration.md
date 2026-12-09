# Onicode Integration Spec (`FarmDeviceHost`)

This document specifies how [`aislopware/onicode`](https://github.com/aislopware/onicode) integrates with `devicefarm` (`farm`) as a first-class device source, superseding `SimlockDeviceHost` while keeping full compatibility with Onicode's Code Mode (`device.*`), MCP device toolkit, Desktop Device Workspace, and Mobile preview player.

---

## 1. Integration Strategy

Onicode is a TypeScript / Effect monorepo — **do not** integrate `devicefarm` as a Rust crate dependency. Support two clean modes:

1. **Remote Hub / Fleet Mode (Primary — zero CLI dependency on the Onicode server):**
   - `apps/server/src/device/FarmDeviceHost.ts` communicates directly over HTTP/SSE/WS using Effect `HttpClient` and `DeviceHubProxy` `upstream()`.
   - Works against any self-hosted `farm hub` over Tailscale (zero-token WhoIs) or HTTPS + Bearer token.
2. **Local Zero-Config Mode (Optional — single-machine simulator/emulator pooling):**
   - Pin prebuilt `farm` release binaries in `apps/server/src/tools/pinnedTools.json` via `PinnedTool.ts` (matching `obu` / `cua-driver`) using the versioned release archives (`farm-v<ver>-<target>.tar.gz` + `.sha256`).
   - Onicode connects to the auto-started local `farm daemon` (loopback TCP `127.0.0.1:<port>` + `0600` local bearer token under `~/.farm` / `$FARM_HOME`) to pool local iOS Simulators, Android Emulators, and USB devices with sticky or ephemeral leases.

---

## 2. Contracts & Settings (`packages/contracts`)

Follow Onicode's additive backwards-compatible host pattern (`packages/contracts/src/device.ts`, `settings.ts`, `rpc.ts`):

- Add `FarmDeviceHostConfig` (`kind: "farm"`):
  - `id: string`
  - `label: string`
  - `hubUrl: string` (HTTPS URL, e.g. `https://farm.example.ts.net`, or `http://127.0.0.1:<port>` for local daemon)
  - `token?: SettingsSecretValue` (**optional** — omitted when authenticating via Tailscale WhoIs!)
  - `sticky: boolean` (default `true`; maps to `LeaseRequest.sticky`)
  - `ephemeral?: boolean` (default `false`; clean-slate clone per session)
  - `maxLeases?: number` (validated against `GET /v1/identity` / `GET /v1/whoami` `limits.max_leases`)
  - `maxLeaseMinutes?: number` (validated against `limits.max_minutes`)
  - `iosMode?: "slim" | "full"` (default `"slim"` for virtual iOS simulators)
- Add top-level `farmDeviceHosts` setting array + `farmHosts` wire field + `supportsFarmHosts` capability flag (do not break existing `hosts`, `easHosts`, `simlockHosts`).
- Add `device.farmIdentity` RPC accepting `{ hubUrl, token? }`:
  - Calls `GET {hubUrl}/v1/whoami` (returns `{ principal, kind, display_name, node, ip, admin, limits }`) or `GET {hubUrl}/v1/identity` (returns `{ name, role, principal, display_name, admin, limits }`) with optional `Authorization: Bearer <token>`.
  - `limits` has `{ max_leases, default_minutes, max_minutes }`.
  - Enables Tailscale peer auto-detection (using `packages/tailscale/src/tailscale.ts` + `FARM_HUB` env fallback) with zero-token identity verification in the settings UI.

---

## 3. HTTP, SSE & WebSocket API Contract

### 3.1 Authentication & Status Codes
- **Auth methods:**
  - Tailscale WhoIs (zero-token when hub is reached over tailnet / `tailscale serve` PROXY v2).
  - Hub Bearer token (`Authorization: Bearer <token>`).
  - Scoped single-lease handover token (`POST /v1/leases/{id}/handover`) for untrusted workers/sub-agents.
- **HTTP semantics:**
  - `401 Unauthorized` — missing or invalid credentials.
  - `403 Forbidden` — authenticated caller is not allowed or does not own the lease.
  - `404 Not Found` / `410 Gone` — lease does not exist or has already ended (keep-alive loop treats both as lease ended and prunes the session).
  - Structured error body: `{ "error": "<human message>", "code": "<MACHINE_CODE>", "hint": "<optional>" }` (keeps top-level `"error"` string for backwards compatibility).

### 3.2 Discovery & Live Events
| Operation | Endpoint | Notes |
|---|---|---|
| Caller whoami | `GET /v1/whoami` | Returns `WhoAmI`: `{ principal, kind, display_name, node, ip, admin, limits: { max_leases, default_minutes, max_minutes } }` |
| Scoped identity | `GET /v1/identity` | Returns `IdentityView`: `{ name, role, principal, display_name, admin, limits: { max_leases, default_minutes, max_minutes } }` |
| Concrete devices | `GET /v1/devices` | Returns `DeviceView[]` with `driver` (`android-usb \| android-emulator \| ios-physical \| ios-simulator \| vphone`), `capabilities` (`{ adb, agent_device, stream, mjpeg, screenshot }`), `online`, `disabled`, `state`, and active lease fields |
| Virtual catalog | `GET /v1/catalog` | Returns available virtual simulator/emulator models, OS runtimes, device classes, and agents (`SimlockDeviceHost`-compatible shape; omits `virtualDevices` when virtual devices are supported and emits `"virtualDevices": false` only for physical-only platforms) |
| Hub & agent status | `GET /v1/status` | Returns `version`, `agents[]` (with `agent_device_version`, `drained`, and optional `drain_note`), `queue`, optional `victorialogs` |
| Agent drain / undrain | `POST /v1/agents/{id}/drain`, `POST /v1/agents/{id}/undrain` | Admin-only (`403 ADMIN_ONLY`, blocks handover tokens, `404 AGENT_NOT_FOUND`, `204 No Content`). Optional `{"note": "..."}` on drain. Drained agents are skipped for new leases (surviving reconnects) while existing leases continue unaffected; undrain wakes queued waiters immediately |
| Queue explainability | `GET /v1/queue` | Returns queued lease requests and per-device refusal/wait reasons (including `"agent '<id>' is drained"` when matching devices sit on a drained host) |
| Real-time updates | `GET /v1/events` | `text/event-stream` (SSE) with 15s keep-alive and monotonic `id`; JSON events: `device_changed`, `lease_changed`, `agent_changed`, `queue_changed`, `audit_added`, plus `lagged`. Reconnect triggers a full active-state resync (no server-side `Last-Event-ID` replay) |

`FarmDeviceHost` subscribes to `GET /v1/events` to push instant `DeviceService` PubSub updates and immediately prune closed/expired leases (`endsDevices: true`), falling back to 15s polling on transient disconnect.

### 3.3 Lease Lifecycle & Screenshots
| Operation | Endpoint | Details |
|---|---|---|
| Acquire / Boot | `POST /v1/leases` | Body: `{ device?, exclude_devices?, platform?, kind?, class?, model?, os?, min_os?, mode?, except?, baseline?, sticky, ephemeral?, agent_device: true, minutes, wait?, purpose: "onicode:<threadId>", requester: "onicode:<sessionId>", run_id?, lease_id? }`. Supports `Idempotency-Key` header and atomic rotation via `exclude_devices`. Dropping the HTTP connection mid-prepare cleanly cancels and releases the lease on the hub. |
| Keep-alive | `POST /v1/leases/{id}/renew` | Called every 2 minutes by a `FiberMap` up to `maxLeaseMinutes`. Stop and prune on `404`/`410`. |
| Release / Shutdown | `DELETE /v1/leases/{id}?stop=<bool>` | Set `stop=true` for ephemeral virtual devices or explicit power-off; `stop=false` preserves sticky warm state. |
| Bulk run cleanup | `DELETE /v1/leases?run=<run_id>` | Releases all active leases and cancels queued requests for a CI/eval run. |
| Scoped handover | `POST /v1/leases/{id}/handover` | Returns `{ lease_id, token, expires_at, agent_device_url, stream_url, mjpeg_url, input_ws_url }` scoped strictly to one lease. |
| Screenshot | `GET /v1/leases/{id}/screenshot?format=png` | Accepts hub auth OR lease/handover token. Returns PNG (45s hub timeout covering `devicectl` + `idevicescreenshot` fallback), falling back to the lease's `agent-device` proxy (`imageBase64` or `GET /artifacts/{artifactId}`) when needed. |
| Device logs | `GET /v1/leases/{id}/logs?lines=200&filter=...` | Accepts hub auth OR lease/handover token. Streams recent device logs (`adb logcat -d`, `simctl spawn log show`, or vphone RPC; capped at 1 MiB) as `text/plain; charset=utf-8`. |

---

## 4. Driving Devices via `agent-device` (Code Mode & MCP)

`devicefarm` supports **both** modes seamlessly:

1. **Per-Lease Endpoint (Preferred for `FarmDeviceHost`):**
   - `POST /v1/leases` with `agent_device: true` returns `access.agent_device_url` (with proper `https://` scheme and omitted standard `:443`/`:80` port) and `access.agent_device_token`.
   - `GET /v1/leases/{id}/agent-device/health` is unauthenticated for active leases (`404`/`410` if missing/ended, `400 AGENT_DEVICE_DISABLED` if the lease was created without `agent_device`) and returns `{ "ok": true, "service": "agent-device-proxy", "rpcProtocolVersion": 3, "capabilities": ["checked-rpc"] }`.
   - `FarmDeviceHost.agentEndpoint(deviceId)` returns `{ baseUrl: access.agent_device_url, token: access.agent_device_token, agentDeviceId: null }`.
   - When `agentDeviceId === null`, Onicode's `AgentDeviceClients.ts` and `AgentDeviceShim.ts` omit client-side targeting and let the hub pin every RPC (`POST /rpc` and `POST /rpc/checked`, accepting both `agent_device.command` and `agent-device.command`, up to 64 MiB body) to the leased device — including re-injecting `iosSimulatorDeviceSet` for isolated simulators and targeting `"device"` for freshly booted vphones without a CoreDevice UDID.
   - On `POST /rpc/checked`, the hub validates `x-agent-device-rpc-protocol: 3` and automatically rewrites upstream `/rpc/checked` to `/rpc` when the target host runs `agent-device < 0.21.46` (preventing 404s during rolling upgrades).
   - `POST /upload/preflight` responses have `upload.url` rewritten to `{public_hub_url}{mount_prefix}/upload/direct/{uploadId}` and internal proxy auth headers stripped from `upload.headers` so internal proxy tokens are never leaked.
2. **Unified `/v1/agent-device` Front (Drop-In Compatibility with `SimlockDeviceHost` & `agent-device open`):**
   - `GET /v1/agent-device/health` advertises `"service": "agent-device-proxy"`, `"rpcProtocolVersion": 3`, and `"capabilities": ["checked-rpc"]`.
   - `ANY /v1/agent-device/{*rest}` accepts `agent_device.lease.allocate`, `heartbeat`, `release` (returning both the `agent-device 0.21.47` `{ ok, data: { lease: { leaseId, deviceId, deviceKey, platform, expiresAt }, reused } }` envelope and flat fields), and `command`, translating them into hub leases automatically.
   - Multi-lease HTTP uploads and artifact downloads (`/upload/direct/*`, `/artifacts/*`) disambiguate via `x-agent-device-lease-id` (or `x-farm-lease-id` / `leaseId` query param) and accept either caller hub auth or the lease's `agent_device_token`.
   - Allows existing `agent-device connect proxy --daemon-base-url <hub>/v1/agent-device` workflows and `scripts/mobile-behavior/pool.ts` to run unmodified against `farm`.

---

## 5. Live Screen Streaming & Interactive Input (`DeviceHubProxy`)

`devicefarm` implements the exact `serve-sim` wire protocol already decoded by Onicode's `AvccDemuxer` and `DeviceStreamClient` (`packages/client-runtime/src/device/stream.ts`), requiring **zero client-side decoder changes**:

| Onicode `DeviceHubProxy` Path | `FarmDeviceHost.upstream()` Target | Wire Protocol |
|---|---|---|
| `GET /vendor/serve-sim/helper/<id>/stream.avcc` | `GET {hubUrl}/v1/leases/{leaseId}/stream` | Framed AVCC: `[u32 BE len][u8 tag]` (`1` = `avcC`, `2` = keyframe, `3` = delta, `4` = seed JPEG, `7` = end JSON `{"reason":...}`) |
| `GET /vendor/serve-sim/helper/<id>/stream.mjpeg` | `GET {hubUrl}/v1/leases/{leaseId}/stream.mjpeg` | `multipart/x-mixed-replace; boundary=frame` with per-frame magic-byte `Content-Type` (`image/jpeg` or `image/png`; universal fallback when AVCC is unavailable or on iOS WebView mobile) |
| `WS /vendor/serve-sim/helper/ws?device=<id>` | `WS {hubUrl}/v1/leases/{leaseId}/input` | Binary tagged JSON: server `0x83` admitted, `0x82` `ScreenConfig { width, height, orientation, inputUnavailable? }` (always reports real device/frame dimensions; `inputUnavailable: true` for all iOS drivers until iOS HID/touch forwarding is bridged); client `0x03` touch, `0x04` button, `0x06` HID key (with Shift tracking on Android), `0x07` orientation; WS close `4001` on lease end |

Auth headers on `upstream()` forward the lease's `Authorization: Bearer <handover_or_lease_token>` (or hub Bearer token / Tailscale identity). Both Desktop (`DeviceWorkspace.tsx`, `ThreadPreviewMiniPlayer.tsx`) and Mobile (`threadDevicePreviews.ts`) set `serveSimOnly={host?.kind === "farm" || host?.kind === "simlock"}` and inspect `device.capabilities.stream` / `mjpeg` to pick AVCC or MJPEG automatically.

---

## 6. Desktop & Mobile UI Wiring Status (`aislopware/onicode`)

Onicode has replaced `SimlockDeviceHost` with the stable `FarmDeviceHost` in **Settings -> Devices** (no Labs gate).

1. **`DeviceSourcesSettings.tsx` + `FarmDeviceHostEditor.tsx` (Settings -> Devices):**
   - **Add source -> Device Farm** flow with Tailscale peer discovery, optional `SecretSourceInput` token (not required when Tailscale WhoIs succeeds), live `device.farmIdentity` verification showing effective `limits`, and sticky vs ephemeral toggle.
2. **`DeviceWorkspace.tsx` & `DeviceControlsRail.tsx`:**
   - Host-shell `run()` drawer controls are disabled (`code: 127`) for remote farm hosts.
   - Shutdown action is labeled **"Return device to farm"** (with optional stop toggle for virtual devices).
   - Screenshot toolbar button uses `GET /v1/leases/{id}/screenshot?format=png` (guaranteed PNG across all drivers).
   - Queue wait explanations from `GET /v1/queue` are displayed when a boot/lease is waiting for capacity.
3. **Multi-hub CLI & TUI management:**
   - Users can configure and switch hubs with `farm join`, `farm use`, `farm leave`, `farm hub ls --probe`, `farm hub agents|drain|undrain`, `farm agent join|leave|status`, and `farm config show|set|unset` (or switch hubs live in `farm tui` via `H` and drain/undrain agents via `D`), sharing `~/.config/farm/config.toml` (`0600`) cleanly alongside Onicode's `farmDeviceHosts` settings.
4. **Replacement of `SimlockDeviceHost`:**
   - `FarmDeviceHost` supersedes `SimlockDeviceHost` as a stable host in **Settings -> Devices** without a Labs gate, while `farm` retains `/v1/identity`, `/v1/catalog`, `/v1/status`, unified `/v1/agent-device`, `/v1/leases/{id}/renew`, `/v1/leases/{id}/stream`, and `/v1/leases/{id}/input` compatibility for external CLI/proxy callers.
