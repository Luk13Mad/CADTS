package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// DiscoveryDocument represents relevant fields from OpenID Provider Configuration.
type DiscoveryDocument struct {
	Issuer                string `json:"issuer"`
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	JWKSURI               string `json:"jwks_uri"`
}

type JWK struct {
	KeyID     string `json:"kid"`
	KeyType   string `json:"kty"`
	Algorithm string `json:"alg,omitempty"`
	Use       string `json:"use,omitempty"`
	N         string `json:"n,omitempty"`
	E         string `json:"e,omitempty"`
	Curve     string `json:"crv,omitempty"`
	X         string `json:"x,omitempty"`
	Y         string `json:"y,omitempty"`
}

type jwkSet struct {
	Keys []JWK `json:"keys"`
}

// Claims holds standard OIDC/JWT verification claims and CADTS admission attributes.
type Claims struct {
	Issuer    string   `json:"iss"`
	Subject   string   `json:"sub"`
	Audience  Audience `json:"aud"`
	ExpiresAt int64    `json:"exp"`
	NotBefore int64    `json:"nbf,omitempty"`
	IssuedAt  int64    `json:"iat,omitempty"`
	Nonce     string   `json:"nonce,omitempty"`
	Scope     string   `json:"scope,omitempty"`
	SCP       []string `json:"scp,omitempty"`
	Email     string   `json:"email,omitempty"`
	Name      string   `json:"name,omitempty"`
	ProjectID string   `json:"project_id,omitempty"`
	Projects  []string `json:"cadts_projects,omitempty"`
}

// Audience decodes either a single JSON string or a string array per RFC 7519.
type Audience []string

func (a *Audience) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	var single string
	if err := json.Unmarshal(data, &single); err == nil {
		*a = []string{single}
		return nil
	}
	var multi []string
	if err := json.Unmarshal(data, &multi); err != nil {
		return err
	}
	*a = multi
	return nil
}

// HasScope reports whether claims grant the required OAuth scope.
func (c Claims) HasScope(required string) bool {
	if required == "" {
		return true
	}
	if slices.Contains(strings.Fields(c.Scope), required) {
		return true
	}
	return slices.Contains(c.SCP, required)
}

// AllowsProject checks optional project admission claims when present.
func (c Claims) AllowsProject(projectID string) bool {
	if projectID == "" {
		return false
	}
	if c.ProjectID != "" {
		return c.ProjectID == projectID
	}
	if len(c.Projects) > 0 {
		return slices.Contains(c.Projects, projectID)
	}
	return true
}

// JWKSClient verifies RS256 and ES256 compact JWTs using cached OIDC/JWKS keys.
type JWKSClient struct {
	IssuerURL         string
	JWKSURI           string
	AllowLoopbackHTTP bool
	Client            *http.Client
	Now               func() time.Time

	mu        sync.RWMutex
	discovery *DiscoveryDocument
	keys      map[string]parsedKey
	fetchedAt time.Time
}

type parsedKey struct {
	alg string
	pub crypto.PublicKey
}

func (c *JWKSClient) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *JWKSClient) httpClient() *http.Client {
	if c.Client != nil {
		return c.Client
	}
	return &http.Client{Timeout: 10 * time.Second}
}

func validateOIDCURL(raw string, allowLoopback bool) error {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil {
		return fmt.Errorf("invalid OIDC URL %q", raw)
	}
	if u.Scheme == "https" {
		return nil
	}
	if allowLoopback && u.Scheme == "http" {
		if ip := net.ParseIP(u.Hostname()); (ip != nil && ip.IsLoopback()) || strings.EqualFold(u.Hostname(), "localhost") || strings.HasSuffix(u.Hostname(), ".test") {
			return nil
		}
	}
	return fmt.Errorf("OIDC URL %q requires HTTPS", raw)
}

// Discovery fetches and caches /.well-known/openid-configuration.
func (c *JWKSClient) Discovery(ctx context.Context) (DiscoveryDocument, error) {
	c.mu.RLock()
	cached := c.discovery
	c.mu.RUnlock()
	if cached != nil {
		return *cached, nil
	}

	if err := validateOIDCURL(c.IssuerURL, c.AllowLoopbackHTTP); err != nil {
		return DiscoveryDocument{}, err
	}
	u := strings.TrimRight(c.IssuerURL, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return DiscoveryDocument{}, err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return DiscoveryDocument{}, fmtErr("fetch OIDC discovery", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return DiscoveryDocument{}, fmt.Errorf("OIDC discovery HTTP %d", resp.StatusCode)
	}
	var doc DiscoveryDocument
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&doc); err != nil {
		return DiscoveryDocument{}, fmtErr("decode OIDC discovery", err)
	}
	if doc.Issuer != strings.TrimRight(c.IssuerURL, "/") && doc.Issuer != c.IssuerURL {
		return DiscoveryDocument{}, fmt.Errorf("discovery issuer %q does not match %q", doc.Issuer, c.IssuerURL)
	}
	if doc.JWKSURI == "" {
		return DiscoveryDocument{}, errors.New("discovery document missing jwks_uri")
	}

	c.mu.Lock()
	c.discovery = &doc
	c.mu.Unlock()
	return doc, nil
}

func (c *JWKSClient) loadKeys(ctx context.Context, forceRefresh bool) (map[string]parsedKey, error) {
	c.mu.RLock()
	keys := c.keys
	fresh := !forceRefresh && len(keys) > 0 && time.Since(c.fetchedAt) < 5*time.Minute
	c.mu.RUnlock()
	if fresh {
		return keys, nil
	}

	jwksURI := c.JWKSURI
	if jwksURI == "" {
		doc, err := c.Discovery(ctx)
		if err != nil {
			return nil, err
		}
		jwksURI = doc.JWKSURI
	}
	if err := validateOIDCURL(jwksURI, c.AllowLoopbackHTTP); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jwksURI, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, fmtErr("fetch JWKS", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("JWKS HTTP %d", resp.StatusCode)
	}
	var set jwkSet
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&set); err != nil {
		return nil, fmtErr("decode JWKS", err)
	}
	parsed := make(map[string]parsedKey, len(set.Keys))
	for _, k := range set.Keys {
		if k.KeyID == "" {
			continue
		}
		pub, err := parseJWKPublicKey(k)
		if err != nil {
			continue
		}
		parsed[k.KeyID] = parsedKey{alg: k.Algorithm, pub: pub}
	}
	if len(parsed) == 0 {
		return nil, errors.New("JWKS contained no supported signing keys")
	}

	c.mu.Lock()
	c.keys = parsed
	c.fetchedAt = time.Now()
	c.mu.Unlock()
	return parsed, nil
}

func parseJWKPublicKey(k JWK) (crypto.PublicKey, error) {
	switch k.KeyType {
	case "RSA":
		nb, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil {
			return nil, err
		}
		eb, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil {
			return nil, err
		}
		n := new(big.Int).SetBytes(nb)
		e := int(new(big.Int).SetBytes(eb).Int64())
		if e < 2 {
			return nil, errors.New("invalid RSA exponent")
		}
		return &rsa.PublicKey{N: n, E: e}, nil
	case "EC":
		if k.Curve != "P-256" {
			return nil, fmt.Errorf("unsupported curve %q", k.Curve)
		}
		xb, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil {
			return nil, err
		}
		yb, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil {
			return nil, err
		}
		pub := &ecdsa.PublicKey{
			Curve: elliptic.P256(),
			X:     new(big.Int).SetBytes(xb),
			Y:     new(big.Int).SetBytes(yb),
		}
		if !pub.Curve.IsOnCurve(pub.X, pub.Y) {
			return nil, errors.New("EC point not on curve")
		}
		return pub, nil
	default:
		return nil, fmt.Errorf("unsupported kty %q", k.KeyType)
	}
}

type jwtHeader struct {
	Algorithm string `json:"alg"`
	KeyID     string `json:"kid"`
}

// Verify parses and validates signature, issuer, audience, lifetime, and optional nonce.
func (c *JWKSClient) Verify(ctx context.Context, rawToken, expectedAudience, expectedNonce string) (Claims, error) {
	parts := strings.Split(rawToken, ".")
	if len(parts) != 3 {
		return Claims{}, errors.New("malformed JWT")
	}
	hdrRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Claims{}, errors.New("invalid JWT header encoding")
	}
	var hdr jwtHeader
	if err := json.Unmarshal(hdrRaw, &hdr); err != nil {
		return Claims{}, errors.New("invalid JWT header JSON")
	}
	if hdr.Algorithm != "RS256" && hdr.Algorithm != "ES256" {
		return Claims{}, fmt.Errorf("unsupported JWT algorithm %q", hdr.Algorithm)
	}

	keys, err := c.loadKeys(ctx, false)
	if err != nil {
		return Claims{}, err
	}
	pk, ok := keys[hdr.KeyID]
	if !ok {
		keys, err = c.loadKeys(ctx, true)
		if err != nil {
			return Claims{}, err
		}
		pk, ok = keys[hdr.KeyID]
		if !ok {
			return Claims{}, fmt.Errorf("unknown signing key %q", hdr.KeyID)
		}
	}
	if pk.alg != "" && pk.alg != hdr.Algorithm {
		return Claims{}, fmt.Errorf("JWT algorithm %q does not match JWK alg %q", hdr.Algorithm, pk.alg)
	}

	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Claims{}, errors.New("invalid JWT signature encoding")
	}
	signingInput := parts[0] + "." + parts[1]
	digest := sha256.Sum256([]byte(signingInput))
	if err := verifySignature(hdr.Algorithm, pk.pub, digest[:], sig); err != nil {
		return Claims{}, err
	}

	payloadRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Claims{}, errors.New("invalid JWT payload encoding")
	}
	var claims Claims
	if err := json.Unmarshal(payloadRaw, &claims); err != nil {
		return Claims{}, errors.New("invalid JWT claims JSON")
	}
	if claims.Issuer != c.IssuerURL && claims.Issuer != strings.TrimRight(c.IssuerURL, "/") {
		return Claims{}, fmt.Errorf("unexpected token issuer %q", claims.Issuer)
	}
	if claims.Subject == "" {
		return Claims{}, errors.New("token missing subject claim")
	}
	if expectedAudience != "" && !slices.Contains(claims.Audience, expectedAudience) {
		return Claims{}, fmt.Errorf("token audience %v does not include %q", claims.Audience, expectedAudience)
	}
	now := c.now().Unix()
	const skew = 30
	if claims.ExpiresAt == 0 || now-skew >= claims.ExpiresAt {
		return Claims{}, errors.New("token is expired")
	}
	if claims.NotBefore != 0 && now+skew < claims.NotBefore {
		return Claims{}, errors.New("token is not active yet")
	}
	if expectedNonce != "" && claims.Nonce != expectedNonce {
		return Claims{}, errors.New("token nonce mismatch")
	}
	return claims, nil
}

func verifySignature(alg string, pub crypto.PublicKey, digest, sig []byte) error {
	switch alg {
	case "RS256":
		rsaPub, ok := pub.(*rsa.PublicKey)
		if !ok {
			return errors.New("key type mismatch for RS256")
		}
		if err := rsa.VerifyPKCS1v15(rsaPub, crypto.SHA256, digest, sig); err != nil {
			return errors.New("invalid RS256 signature")
		}
		return nil
	case "ES256":
		ecPub, ok := pub.(*ecdsa.PublicKey)
		if !ok {
			return errors.New("key type mismatch for ES256")
		}
		if len(sig) != 64 {
			return errors.New("invalid ES256 signature length")
		}
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		if !ecdsa.Verify(ecPub, digest, r, s) {
			return errors.New("invalid ES256 signature")
		}
		return nil
	default:
		return fmt.Errorf("unsupported algorithm %q", alg)
	}
}

// SignJWT creates a compact JWS signed by priv (*rsa.PrivateKey for RS256 or
// *ecdsa.PrivateKey for ES256). Used by tests and test issuers.
func SignJWT(kid string, priv crypto.Signer, claims Claims) (string, error) {
	alg := "RS256"
	if _, ok := priv.(*ecdsa.PrivateKey); ok {
		alg = "ES256"
	}
	hdrRaw, err := json.Marshal(jwtHeader{Algorithm: alg, KeyID: kid})
	if err != nil {
		return "", err
	}
	claimsRaw, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	input := base64.RawURLEncoding.EncodeToString(hdrRaw) + "." + base64.RawURLEncoding.EncodeToString(claimsRaw)
	sum := sha256.Sum256([]byte(input))

	var sig []byte
	switch k := priv.(type) {
	case *rsa.PrivateKey:
		sig, err = rsa.SignPKCS1v15(rand.Reader, k, crypto.SHA256, sum[:])
	case *ecdsa.PrivateKey:
		r, s, signErr := ecdsa.Sign(rand.Reader, k, sum[:])
		if signErr != nil {
			return "", signErr
		}
		sig = make([]byte, 64)
		rb, sb := r.Bytes(), s.Bytes()
		copy(sig[32-len(rb):32], rb)
		copy(sig[64-len(sb):64], sb)
	default:
		return "", fmt.Errorf("unsupported signer type %T", priv)
	}
	if err != nil {
		return "", err
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// PublicJWK converts an RSA or ECDSA P-256 public key into a JWK entry.
func PublicJWK(kid string, pub crypto.PublicKey) (JWK, error) {
	switch k := pub.(type) {
	case *rsa.PublicKey:
		return JWK{
			KeyID:     kid,
			KeyType:   "RSA",
			Algorithm: "RS256",
			Use:       "sig",
			N:         base64.RawURLEncoding.EncodeToString(k.N.Bytes()),
			E:         base64.RawURLEncoding.EncodeToString(big.NewInt(int64(k.E)).Bytes()),
		}, nil
	case *ecdsa.PublicKey:
		return JWK{
			KeyID:     kid,
			KeyType:   "EC",
			Algorithm: "ES256",
			Use:       "sig",
			Curve:     "P-256",
			X:         base64.RawURLEncoding.EncodeToString(pad32(k.X.Bytes())),
			Y:         base64.RawURLEncoding.EncodeToString(pad32(k.Y.Bytes())),
		}, nil
	default:
		return JWK{}, fmt.Errorf("unsupported public key %T", pub)
	}
}

func pad32(b []byte) []byte {
	if len(b) >= 32 {
		return b[len(b)-32:]
	}
	out := make([]byte, 32)
	copy(out[32-len(b):], b)
	return out
}
