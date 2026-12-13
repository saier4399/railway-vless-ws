# vless-ws-node

Personal VLESS over WebSocket node, zero dependencies, Node.js >= 18.

- Listens on `$PORT` (default `8080`)
- `GET /` returns `ok`
- WebSocket upgrade on `/ws` carries VLESS (TCP only)
- `GET /sub` returns a base64-encoded subscription

Configuration is via environment variables only (nothing secret in this repo):

| Variable | Meaning |
| --- | --- |
| `UUID` | VLESS UUID, required, same value on every service |
| `NODE_US_HOST` | Public domain of the US service |
| `NODE_SG_HOST` | Public domain of the Singapore service |
| `NODE_US_NAME` | Display name of the US node (optional) |
| `NODE_SG_NAME` | Display name of the Singapore node (optional) |

When both host variables are set, `/sub` returns two nodes
(names configurable via `NODE_US_NAME` / `NODE_SG_NAME`) as one base64 blob.
Clients connect on port 443 with TLS, WebSocket transport, path `/ws`,
SNI and Host set to the service domain.

Run locally:

```sh
UUID=<your-uuid> npm start
```
