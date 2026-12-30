# Security Policy

## Supported Versions

Only the current latest release receives security updates. Previous releases are not supported — please upgrade to the latest release.

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues, discussions, or pull requests.**

Instead, report vulnerabilities privately using [GitHub Private Vulnerability Reporting (Security Advisories)](https://github.com/coordinatordb/coordinatordb/security/advisories/new).

Include as much of the following as you can so we can reproduce and fix the issue quickly:

- The affected `coordinatordb --version` and OS/architecture.
- A clear description of the vulnerability and its security impact (for example: authentication or RBAC bypass, privilege escalation, denial of service, memory corruption, or unauthorized file/network access).
- Minimal reproduction steps, SQL statements, or configuration (`config.xml`, with any real secrets removed).
- Any suggested fix or mitigation, if you have one.

## Response Process

1. We will acknowledge receipt of your report within **3 business days**.
2. We will investigate, confirm severity, and work on a fix while keeping your report confidential.
3. Once a fix is ready, we will publish a new release and coordinate public disclosure (and credit you in the advisory if you wish).

## Security Best Practices for Deployments

- Bootstrap an administrator via `COORDINATORDB_ADMIN_USER` / `COORDINATORDB_ADMIN_PASSWORD` (or `COORDINATORDB_ADMIN_PASSWORD_FILE`) or `CREATE USER ... ADMIN` before exposing the native TCP listener beyond loopback.
- Enable TLS on the native TCP listener (`<native><tls>`) for non-loopback traffic.
- Keep the HTTP listener (`:24702`) on loopback (enforced by default) and terminate HTTPS through a reverse proxy when remote HTTP or Playground access is needed. See the [Security Overview](https://coordinatordb.com/docs/operations/security/overview) and [Reverse Proxy Guide](https://coordinatordb.com/docs/server/reverse-proxy).

## Verifying Releases and SBOMs

Every official GitHub release publishes signed build provenance attestations, Software Bill of Materials (SBOM) files in both SPDX (`coordinatordb.spdx.json`) and CycloneDX (`coordinatordb.cdx.json`) formats, and keyless Sigstore Cosign signatures.

### Verify Release Archives

Using the [GitHub CLI](https://cli.github.com/):

```bash
gh attestation verify coordinatordb-x86_64-unknown-linux-gnu.tar.gz \
  --repo coordinatordb/coordinatordb
```

Using [Cosign](https://docs.sigstore.dev/) and `SHA256SUMS.txt`:

```bash
cosign verify-blob SHA256SUMS.txt \
  --bundle SHA256SUMS.txt.sigstore.json \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/coordinatordb/coordinatordb/\.github/workflows/release\.yml@'

sha256sum -c --ignore-missing SHA256SUMS.txt
```

### Verify Docker Images

```bash
# GitHub Artifact Attestation (SLSA provenance)
gh attestation verify oci://ghcr.io/coordinatordb/coordinatordb:latest \
  --repo coordinatordb/coordinatordb

# Sigstore Cosign signature (works for both GHCR and Docker Hub)
cosign verify ghcr.io/coordinatordb/coordinatordb:latest \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github\.com/coordinatordb/coordinatordb/\.github/workflows/release\.yml@'
```
