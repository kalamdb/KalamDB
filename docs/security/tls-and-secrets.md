# TLS and Secrets Guide (Actix + KalamDB)

This guide explains how to secure transport and secrets for KalamDB.

## 1) TLS architecture for KalamDB

KalamDB has two traffic planes:

1. **Client/API plane (Actix HTTP server)**
   - Serves API and WebSocket endpoints.
   - In current runtime flow, Actix is typically bound as HTTP/h2c and is expected to run behind a TLS termination layer.

2. **Cluster inter-node plane (gRPC Raft + cluster RPC)**
   - Node-to-node communication.
   - Supports mTLS via `cluster.rpc_tls`.

## 2) Recommended: install SSL for Actix using reverse proxy

For end users and production operators, this is the safest and simplest path.

### Option A: Caddy (automatic certificates)

Example Caddyfile:

```caddy
kalamdb.example.com {
  encode gzip

  reverse_proxy 127.0.0.1:2900 {
    header_up X-Forwarded-For {remote_host}
    header_up X-Real-IP {remote_host}
    header_up X-Forwarded-Proto https
  }
}
```

### Option B: Nginx (Let’s Encrypt or managed certs)

```nginx
server {
  listen 443 ssl http2;
  server_name kalamdb.example.com;

  ssl_certificate     /etc/letsencrypt/live/kalamdb.example.com/fullchain.pem;
  ssl_certificate_key /etc/letsencrypt/live/kalamdb.example.com/privkey.pem;

  location / {
    proxy_pass http://127.0.0.1:2900;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-Proto https;
  }
}
```

### Why this is preferred

- Simpler certificate lifecycle management
- Easier OCSP/HSTS/hardening controls
- Keeps app runtime focused on database concerns

## 3) "Install SSL in Actix" directly (custom build path)

If you maintain a custom fork and explicitly want TLS in-process, you can switch the HTTP bind path to a TLS bind (for example Rustls-backed Actix). This is **not** the standard deployment path documented above.

Use this approach only if you need direct TLS in the app process and can own cert rotation/reload + operational complexity.

## 4) Enable mTLS for inter-node gRPC

For any multi-node deployment, enable `cluster.rpc_tls`.

In `backend/server.toml`:

```toml
[cluster]
cluster_id = "prod-cluster"
node_id = 1
rpc_addr = "0.0.0.0:2910"
api_addr = "http://node1.example.com:2900"

[cluster.rpc_tls]
enabled = true
ca_cert_path = "/etc/kalamdb/certs/cluster-ca.pem"
node_cert_path = "/etc/kalamdb/certs/node1.pem"
node_key_path = "/etc/kalamdb/certs/node1.key"

[[cluster.peers]]
node_id = 2
rpc_addr = "node2.example.com:2910"
api_addr = "http://node2.example.com:2900"
rpc_server_name = "node2.cluster.local"
```

### Validation behavior when mTLS is enabled

KalamDB config validation requires:

- `ca_cert_path`
- `node_cert_path`
- `node_key_path`
- `rpc_server_name` per peer

If these are missing, startup/config validation fails.

## 5) Secret generation and storage

### JWT signing secret

Leave `auth.jwt_secret` as `auto` for a single node. The first start writes `{data_path}/secrets/jwt.key` and later starts reuse that file. The secret is not printed.

Set an explicit secret when a cluster or an external secret store must share one value:

```bash
export KALAMDB_JWT_SECRET="$(openssl rand -base64 32)"
```

`KALAMDB_JWT_SECRET` overrides `auto`. An explicit value must be at least 32 characters. Cluster nodes refuse to start until they all receive the same explicit secret.

### Useful security env overrides

- `KALAMDB_JWT_SECRET`
- `KALAMDB_JWT_TRUSTED_ISSUERS`
- `KALAMDB_RATE_LIMIT_AUTH_REQUESTS_PER_IP_PER_SEC`
- `KALAMDB_CLUSTER_RPC_TLS_ENABLED`
- `KALAMDB_CLUSTER_RPC_TLS_CA_CERT_PATH`
- `KALAMDB_CLUSTER_RPC_TLS_NODE_CERT_PATH`
- `KALAMDB_CLUSTER_RPC_TLS_NODE_KEY_PATH`

## 6) Secret management best practices

- Keep secrets out of git and container images.
- Use secret managers (Vault/KMS/SSM/Kubernetes Secrets).
- Rotate JWT signing secrets with a planned token cutover window.
- Restrict file permissions on cert/key material (`600` keys, least privilege service account).
- Never share node private keys between cluster members.

## 7) Certificate lifecycle best practices

- Use an internal CA for cluster mTLS.
- Use unique certificate/key per node.
- Rotate node certs periodically.
- Validate SAN/CN alignment with `rpc_server_name`.
- Monitor expiration and alert early (for example at 30/14/7 days).

## 8) Post-quantum TLS (hybrid key exchange)

After the NSA / CISA PQC guidance (December 2026) and the [Rust Foundation note on post-quantum cryptography](https://rustfoundation.org/media/rust-post-quantum-cryptography-and-you/), KalamDB prefers hybrid post-quantum key exchange on every rustls path that terminates TLS in-process.

### What KalamDB does in-process

With **rustls 0.23.48+** and the **aws-lc-rs** CryptoProvider (installed at process start in `kalamdb-server` and `kalam` CLI; clients via `link-common`):

- Cluster RPC mTLS, Postgres wire TLS, and Rust / Python / CLI HTTPS clients prefer **X25519MLKEM768** when the peer offers it.
- Classical fallback prefers **P-384** ahead of X25519 / P-256 (rustls 0.23.48 aws-lc-rs defaults).
- The `ring` provider has no PQC groups; KalamDB does not use it as the process default.

### Reverse proxy (client/API plane)

Actix still typically sits behind a TLS terminator. Prefer **TLS 1.3** with **X25519MLKEM768** on that proxy:

| Proxy | Verified requirement | Source |
| --- | --- | --- |
| **Caddy** | **2.10.0+** enables `x25519mlkem768` by default | [Caddy 2.10.0 release notes](https://github.com/caddyserver/caddy/releases/tag/v2.10.0); [tls directive `curves`](https://caddyserver.com/docs/caddyfile/directives/tls) |
| **nginx + OpenSSL** | Build/link against **OpenSSL 3.5.0+**; leave `ssl_ecdh_curve` unset (or include `X25519MLKEM768`) so OpenSSL's default group list applies | [NGINX Community Blog — PQC support](https://blog.nginx.org/blog/pqc-nginx) (updated 4 Dec 2026); OpenSSL 3.5 defaults |

Do not claim a specific nginx *version* alone is enough: the OpenSSL it was linked against decides PQC availability.

### Cluster mTLS certificates

For every multi-node deployment, enable `cluster.rpc_tls` and use **P-384 (ECDSA)** certificates for node identity. Hybrid PQ applies to the key *exchange*; ECDSA P-384 remains a strong classical choice for the certificates themselves under rustls 0.23.48's classical preference order.

### Not a PQ key-exchange concern

Internal JWTs signed with **HS256** and password hashing with **bcrypt** are authentication/integrity mechanisms, not TLS key exchange. Upgrading those algorithms is a separate crypto-agility decision and is out of scope for this TLS PQC path.
