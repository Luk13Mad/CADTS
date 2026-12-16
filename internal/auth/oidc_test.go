package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/remote"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type testOIDCIssuer struct {
	mu           sync.Mutex
	issuer       string
	rsaKey       *rsa.PrivateKey
	ecKey        *ecdsa.PrivateKey
	activeKID    string
	codes        map[string]issuedCode
	refreshValid bool
	now          time.Time
}

type issuedCode struct {
	sub          string
	email        string
	nonce        string
	challenge    string
	clientID     string
	accessToken  string
	refreshToken string
}

func newTestOIDCIssuer(t *testing.T) (*testOIDCIssuer, *http.Client) {
	t.Helper()
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	iss := &testOIDCIssuer{
		issuer:       "https://idp.example.test",
		rsaKey:       rsaKey,
		ecKey:        ecKey,
		activeKID:    "rsa-1",
		codes:        make(map[string]issuedCode),
		refreshValid: true,
		now:          time.Now().UTC(),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(DiscoveryDocument{
			Issuer:                iss.issuer,
			AuthorizationEndpoint: iss.issuer + "/authorize",
			TokenEndpoint:         iss.issuer + "/token",
			JWKSURI:               iss.issuer + "/jwks.json",
		})
	})
	mux.HandleFunc("GET /jwks.json", func(w http.ResponseWriter, r *http.Request) {
		rsaJWK, _ := PublicJWK("rsa-1", &iss.rsaKey.PublicKey)
		ecJWK, _ := PublicJWK("ec-1", &iss.ecKey.PublicKey)
		_ = json.NewEncoder(w).Encode(jwkSet{Keys: []JWK{rsaJWK, ecJWK}})
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		iss.mu.Lock()
		defer iss.mu.Unlock()
		switch r.Form.Get("grant_type") {
		case "authorization_code":
			code := r.Form.Get("code")
			rec, ok := iss.codes[code]
			if !ok {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
				return
			}
			delete(iss.codes, code)
			if PKCEChallenge(r.Form.Get("code_verifier")) != rec.challenge {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
				return
			}
			idTok, _ := SignJWT(iss.activeKID, iss.rsaKey, Claims{
				Issuer:    iss.issuer,
				Subject:   rec.sub,
				Audience:  []string{rec.clientID},
				Nonce:     rec.nonce,
				Email:     rec.email,
				Name:      rec.sub,
				ExpiresAt: iss.now.Add(10 * time.Minute).Unix(),
			})
			_ = json.NewEncoder(w).Encode(tokenResponse{
				AccessToken:  rec.accessToken,
				RefreshToken: rec.refreshToken,
				TokenType:    "Bearer",
				ExpiresIn:    300,
				Scope:        "openid profile models",
				IDToken:      idTok,
			})
		case "refresh_token":
			if !iss.refreshValid {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
				return
			}
			_ = json.NewEncoder(w).Encode(tokenResponse{
				AccessToken:  "refreshed-grant-token",
				RefreshToken: "refresh-2",
				TokenType:    "Bearer",
				ExpiresIn:    300,
			})
		case "urn:ietf:params:oauth:grant-type:token-exchange":
			subTok := r.Form.Get("subject_token")
			aud := r.Form.Get("audience")
			scope := r.Form.Get("scope")
			jwtTok, _ := SignJWT("ec-1", iss.ecKey, Claims{
				Issuer:    iss.issuer,
				Subject:   subTok,
				Audience:  []string{aud},
				Scope:     scope,
				Projects:  []string{"proj-1"},
				ExpiresAt: iss.now.Add(5 * time.Minute).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]string{
				"access_token": jwtTok,
				"token_type":   "Bearer",
			})
		}
	})
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w.Result(), nil
	})}
	return iss, client
}

func TestSecretBoxAndJWTVerification(t *testing.T) {
	box, err := NewSecretBox("top-secret-key")
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := box.Seal([]byte("grant-secret"))
	if err != nil {
		t.Fatal(err)
	}
	opened, err := box.Open(sealed)
	if err != nil || string(opened) != "grant-secret" {
		t.Fatalf("SecretBox mismatch: %q, err=%v", opened, err)
	}
	sealed[len(sealed)-1] ^= 0xff
	if _, err := box.Open(sealed); err == nil {
		t.Fatal("expected tampered ciphertext failure")
	}

	iss, client := newTestOIDCIssuer(t)
	jwks := &JWKSClient{IssuerURL: iss.issuer, Client: client, Now: func() time.Time { return iss.now }}
	tok, err := SignJWT("ec-1", iss.ecKey, Claims{
		Issuer:    iss.issuer,
		Subject:   "alice",
		Audience:  []string{"cadts-api"},
		Scope:     "fit mean",
		ProjectID: "proj-1",
		ExpiresAt: iss.now.Add(time.Minute).Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	claims, err := jwks.Verify(t.Context(), tok, "cadts-api", "")
	if err != nil || claims.Subject != "alice" || !claims.HasScope("fit") || !claims.AllowsProject("proj-1") {
		t.Fatalf("Verify ES256 claims unexpected: %+v, err=%v", claims, err)
	}
	if _, err := jwks.Verify(t.Context(), tok, "wrong-aud", ""); err == nil {
		t.Fatal("expected audience rejection")
	}
}

func TestOIDCBrowserLoginCSRFBearerAndGrantRefresh(t *testing.T) {
	iss, idpClient := newTestOIDCIssuer(t)
	mem := NewMemoryAuthStore()
	mem.MapIdentity(iss.issuer, "alice-sub", "alice")

	now := iss.now
	auth, err := NewOIDCAuthenticator(OIDCConfig{
		IssuerURL:    iss.issuer,
		ClientID:     "cadts-web",
		ClientSecret: "web-secret",
		PublicOrigin: "https://cadts.example.test",
		APIAudience:  "cadts-api",
		AllowRefresh: true,
		Sessions:     mem,
		Grants:       mem,
		Identities:   mem,
		Client:       idpClient,
		Now:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	h := auth.Handler()

	// 1. Start login and capture PKCE challenge + state + nonce.
	loginReq := httptest.NewRequest("GET", "/auth/login?return_to=/projects/proj-1", nil)
	loginRec := httptest.NewRecorder()
	h.ServeHTTP(loginRec, loginReq)
	if loginRec.Code != http.StatusFound {
		t.Fatalf("expected 302 login redirect, got %d", loginRec.Code)
	}
	loc, _ := url.Parse(loginRec.Header().Get("Location"))
	q := loc.Query()
	iss.mu.Lock()
	iss.codes["code-1"] = issuedCode{
		sub:          "alice-sub",
		nonce:        q.Get("nonce"),
		challenge:    q.Get("code_challenge"),
		clientID:     "cadts-web",
		accessToken:  "sub-alice",
		refreshToken: "refresh-1",
	}
	iss.mu.Unlock()

	// 2. Callback completes sign-in, sets HttpOnly session cookie + CSRF cookie.
	cbReq := httptest.NewRequest("GET", "/auth/callback?code=code-1&state="+url.QueryEscape(q.Get("state")), nil)
	cbRec := httptest.NewRecorder()
	h.ServeHTTP(cbRec, cbReq)
	if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/projects/proj-1" {
		t.Fatalf("unexpected callback response: %d loc=%q body=%s", cbRec.Code, cbRec.Header().Get("Location"), cbRec.Body)
	}
	var sessCookie, csrfCookie *http.Cookie
	for _, c := range cbRec.Result().Cookies() {
		if c.Name == SessionCookieName {
			sessCookie = c
		} else if c.Name == CSRFCookieName {
			csrfCookie = c
		}
	}
	if sessCookie == nil || !sessCookie.HttpOnly || !sessCookie.Secure || csrfCookie == nil || csrfCookie.Value == "" {
		t.Fatalf("missing expected cookies: sess=%v csrf=%v", sessCookie, csrfCookie)
	}

	// 3. Identify accepts session on GET, requires CSRF on POST.
	apiGet := httptest.NewRequest("GET", "/api/v1/session", nil)
	apiGet.AddCookie(sessCookie)
	if uid, err := auth.Identify(apiGet); err != nil || uid != "alice" {
		t.Fatalf("expected alice on GET, got %q err=%v", uid, err)
	}
	apiPostNoCSRF := httptest.NewRequest("POST", "/api/v1/projects", nil)
	apiPostNoCSRF.AddCookie(sessCookie)
	if _, err := auth.Identify(apiPostNoCSRF); err == nil {
		t.Fatal("expected CSRF rejection on POST without header")
	}
	apiPostCSRF := httptest.NewRequest("POST", "/api/v1/projects", nil)
	apiPostCSRF.AddCookie(sessCookie)
	apiPostCSRF.Header.Set(CSRFHeaderName, csrfCookie.Value)
	if uid, err := auth.Identify(apiPostCSRF); err != nil || uid != "alice" {
		t.Fatalf("expected alice with valid CSRF, got %q err=%v", uid, err)
	}

	// 4. Programmatic Bearer JWT works independently of browser cookies.
	bearerTok, _ := SignJWT("rsa-1", iss.rsaKey, Claims{
		Issuer:    iss.issuer,
		Subject:   "alice-sub",
		Audience:  []string{"cadts-api"},
		ExpiresAt: now.Add(time.Minute).Unix(),
	})
	bearerReq := httptest.NewRequest("POST", "/api/v1/projects", nil)
	bearerReq.Header.Set("Authorization", "Bearer "+bearerTok)
	if uid, err := auth.Identify(bearerReq); err != nil || uid != "alice" {
		t.Fatalf("expected alice via bearer JWT, got %q err=%v", uid, err)
	}

	// 5. Browser logout invalidates session even if stale cookie is replayed.
	logoutReq := httptest.NewRequest("POST", "/auth/logout", nil)
	logoutReq.AddCookie(sessCookie)
	logoutReq.Header.Set(CSRFHeaderName, csrfCookie.Value)
	logoutRec := httptest.NewRecorder()
	h.ServeHTTP(logoutRec, logoutReq)
	if logoutRec.Code != http.StatusNoContent {
		t.Fatalf("logout failed: %d", logoutRec.Code)
	}
	if _, err := auth.Identify(apiGet); err == nil {
		t.Fatal("expected invalidated session after logout")
	}

	// 6. Delegated grant survives browser sign-out and refreshes after expiry!
	grantSrc := GrantSource(mem, auth.jwks, idpClient, iss.issuer, "cadts-web", "web-secret", "", func() time.Time { return now })
	now = now.Add(10 * time.Minute)
	exchanger := remote.TokenExchange{
		Endpoint:     iss.issuer + "/token",
		ClientID:     "cadts-worker",
		ClientSecret: "worker-secret",
		Grant:        grantSrc,
		Client:       idpClient,
	}
	providerToken, err := exchanger.Token(t.Context(), model.Caller{ProjectID: "proj-1", UserID: "alice"}, "ref", remote.Connection{Audience: "cadts-provider"}, "fit")
	if err != nil {
		t.Fatalf("expected refreshed token exchange to succeed after logout, got %v", err)
	}

	// Verify provider JWTAuthorizer validates aud, scope, and project admission.
	provAuth := JWTAuthorizer{
		JWKS:     &JWKSClient{IssuerURL: iss.issuer, Client: idpClient, Now: func() time.Time { return iss.now }},
		Audience: "cadts-provider",
	}
	fitHTTPReq := httptest.NewRequest("POST", "/v1/fit", nil)
	fitHTTPReq.Header.Set("Authorization", "Bearer "+providerToken)
	if !provAuth.Authorize(fitHTTPReq, model.Caller{ProjectID: "proj-1", UserID: "alice"}) {
		t.Fatal("expected JWTAuthorizer to allow valid exchanged provider token")
	}
	if provAuth.Authorize(fitHTTPReq, model.Caller{ProjectID: "other-project", UserID: "alice"}) {
		t.Fatal("expected JWTAuthorizer to reject unpermitted project")
	}

	// Revoked refresh token moves worker to ErrReauthorization.
	now = now.Add(10 * time.Minute)
	iss.mu.Lock()
	iss.refreshValid = false
	iss.mu.Unlock()
	if _, err := exchanger.Token(context.Background(), model.Caller{ProjectID: "proj-1", UserID: "alice"}, "ref", remote.Connection{Audience: "cadts-provider"}, "fit"); !errors.Is(err, remote.ErrReauthorization) {
		t.Fatalf("expected ErrReauthorization after grant revocation, got %v", err)
	}
	if strings.Contains(providerToken, "refresh-1") {
		t.Fatal("refresh token leaked into provider token")
	}
}
