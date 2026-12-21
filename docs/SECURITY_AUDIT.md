# Security Audit

## Fixes Applied During Audit
1. **Password hashing upgraded to `PBKDF2WithHmacSHA256`:** 100,000 iterations, 16-byte `SecureRandom` salt, 256-bit derived key, constant-time `MessageDigest.isEqual` verification (using built-in JDK `javax.crypto`, zero extra dependencies).
2. **AUTH rate limiting fixed to track IP address only:** Previously keyed on `ip:ephemeralPort`, allowing trivial bypass via new TCP connections. Verified by opening 11 distinct sockets from `127.0.0.1` and confirming the 11th attempt (even with valid password) is rejected.
3. **`SLOWLOG` secret redaction:** Both `AUTH` commands and `ACL SETUSER <user> ><password>` modifiers are redacted before entering the slowlog ring buffer.
4. **Protocol resource limits:** `RespParser` enforces max line size (`64 KB`), max bulk size (`16 MB` default), max array length (`1,000,000`), and max nesting depth (`16`).

## Verified Security Controls
- Unauthenticated requests rejected with `NOAUTH Authentication required.` when `requirepass` is set.
- `ACL` category enforcement (`+@read`, `-@all`, etc.) returns `NOPERM` on unauthorized commands.
- Plaintext passwords are never echoed in `ACL LIST` (shown as `#<pbkdf2-sha256>`).
- Read-only replica enforcement returns `READONLY` on write commands.

## Remaining Security Risks & Limitations
- **Default open mode:** Without `--requirepass`, user `default` allows unauthenticated access (matches default local Redis behavior; bind to localhost or configure `--requirepass` before exposing on any network).
- **No key-pattern ACL rules:** ACL supports user/password/category/command restrictions, not `~keypattern` restrictions.
- **No `AUTH` rate-limit cap behind NAT/proxies:** IP-based buckets do not parse proxy headers (`X-Forwarded-For`).
- **TLS listener:** Uses JSSE `SSLContext.getInstance("TLS")` with configured keystore. Live TLS handshake/certificate error tests were **NOT RUN** in this audit.
- **No ACL persistence file:** Runtime `ACL SETUSER` changes are held in memory only.
