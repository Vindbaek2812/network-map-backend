# Network Map Backend

A Go service that combines UniFi client/network-device data and Home Assistant ZHA device/entity data into one dashboard-friendly inventory. Integrations are optional at startup and isolated so additional sources can be added later.

## Run with Docker Compose

1. Copy `.env.example` to `.env` and set the integration credentials and addresses. The Go service loads `.env` from the current working directory; existing process environment variables take precedence.
2. Start it locally with Go:

   ```sh
   go run ./cmd/server
   ```

   Or use Docker Compose for deployment:

   ```sh
   docker compose up --build -d
   ```

3. Check `http://localhost:8080/healthz` and read the inventory from `http://localhost:8080/api/v1/snapshot`.

Home Assistant and UniFi must be reachable from the container and use certificates trusted by the host.

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `HTTP_ADDRESS` | `:8080` | HTTP listen address |
| `POLL_INTERVAL` | `30s` | UniFi polling interval |
| `CORS_ALLOWED_ORIGINS` | `*` | Comma-separated dashboard origins; use `*` only on a trusted network |
| `UNIFI_URL` | unset | Base URL for the local UniFi OS console / Network Application |
| `UNIFI_USERNAME` / `UNIFI_PASSWORD` | unset | UniFi controller account |
| `UNIFI_SITE` | `default` | UniFi site name |
| `UNIFI_INSECURE_TLS` | `false` | Skip UniFi TLS certificate verification; only use for a trusted LAN controller with a self-signed certificate |
| `HA_URL` | unset | Home Assistant base URL, e.g. `http://homeassistant.local:8123` |
| `HA_TOKEN` | unset | Home Assistant long-lived access token |
| `HA_REFRESH_INTERVAL` | `5m` | Reconnect interval to refresh ZHA device/entity registries |

UniFi and Home Assistant are enabled independently when their required endpoint and credentials are configured. Create a long-lived access token in your Home Assistant user profile; the account needs permission to read the device and entity registries. Keep real credentials in `.env`, not `.env.example`; `.env` is ignored by Git. UniFi credentials should be for a dedicated, read-only account where possible. Do not expose this service directly to the internet; the API currently has no user authentication.

## API

- `GET /healthz` — liveness check.
- `GET /api/v1/snapshot` — `{ "devices": [...], "connections": [...], "updated_at": "..." }`.
- `GET /api/v1/devices` — current devices.
- `GET /api/v1/connections` — current known links.
- `GET /api/v1/ws` — WebSocket; sends a full snapshot on connect and whenever source data changes.

Device and connection `status` values are `online`, `weak`, `disconnected`, or `unknown`. UniFi wireless signal at or below -75 dBm and ZHA link-quality values below 50 (or RSSI at or below -75 dBm) are treated as weak. HA entity states and attributes are included with each associated ZHA device. If a device has a `via_device_id` parent in Home Assistant's device registry, the API reports that as a `device_association`; it is not necessarily a direct radio hop. Home Assistant's standard ZHA registry does not guarantee a full Zigbee mesh route map, so connections are only emitted when the registry exposes a parent relationship. Device metadata is a string map; network-specific attributes can be added without changing the common device shape.

The UniFi integration uses the UniFi OS `/proxy/network/api/...` endpoints for active clients and network devices. Disconnected clients are retained for the lifetime of the process after first discovery; inventory is currently in memory and is reset on restart.
