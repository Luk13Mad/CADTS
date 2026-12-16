# Hosted Identity & OIDC (`internal/auth`)

Mirrors [internal/auth](../../internal/auth).

## Overview

`internal/auth` implements server-side OIDC authentication, PKCE flows, CSRF-protected browser sessions, programmatic Bearer JWT authentication, encrypted-at-rest delegated user grants (`SubjectGrant` / RFC 8693 OBO), and provider-side JWT validation:

- **JWKS & JWT verification** ([jwt.go](../../internal/auth/jwt.go)): OpenID Discovery + JWKS caching with key rotation refresh, supporting `RS256` and `ES256`, audience (`aud`), expiry (`exp`/`nbf`), `nonce`, `scope`/`scp`, and project admission claims.
- **Encrypted grant persistence** ([crypto.go](../../internal/auth/crypto.go), [store.go](../../internal/auth/store.go)): AES-256-GCM `SecretBox` seals OAuth access and refresh tokens before persisting via `GrantStore` (backed by PostgreSQL `subject_grants` in hosted deployments).
- **Browser & programmatic authentication** ([oidc.go](../../internal/auth/oidc.go)):
  - `GET /auth/login`, `GET /auth/reconsent`, `GET /auth/callback`, `POST /auth/logout` with `HttpOnly` `cadts_session` cookies and `X-CSRF-Token` validation on mutations.
  - `Identify(r)` accepts either a valid `cadts_session` cookie or a programmatic OIDC Bearer JWT (for CLI tools and AI agents) with zero implicit `local-owner` fallback.
  - `GrantSource(...)` resolves the caller's server-side grant for worker RFC 8693 token exchange, refreshing only when permitted by grant policy and returning `remote.ErrReauthorization` otherwise.
- **Provider authorizer** ([provider_jwt.go](../../internal/auth/provider_jwt.go)): validates hosted `reference-provider` Bearer JWTs (`aud`, required operation `scope`, `sub`, and optional project admission).
