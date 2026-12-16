package auth

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/remote"
)

const (
	SessionCookieName = "cadts_session"
	CSRFCookieName    = "cadts_csrf"
	CSRFHeaderName    = "X-CSRF-Token"
)

// OIDCConfig configures server-side Authorization Code + PKCE browser login,
// bearer token verification for programmatic clients, and OBO grant storage.
type OIDCConfig struct {
	IssuerURL         string
	ClientID          string
	ClientSecret      string
	RedirectURL       string
	PublicOrigin      string
	APIAudience       string
	TokenEndpoint     string
	Scopes            []string
	AllowRefresh      bool
	AllowLoopbackHTTP bool
	SessionTTL        time.Duration
	TransactionTTL    time.Duration
	Sessions          SessionStore
	Grants            GrantStore
	Identities        IdentityResolver
	Client            *http.Client
	Now               func() time.Time
}

// OIDCAuthenticator implements hosted browser OIDC login/reconsent/logout and
// dual session-cookie + OIDC-bearer request identification.
type OIDCAuthenticator struct {
	cfg  OIDCConfig
	jwks *JWKSClient
}

// NewOIDCAuthenticator validates cfg and initializes discovery/JWKS verification.
func NewOIDCAuthenticator(cfg OIDCConfig) (*OIDCAuthenticator, error) {
	if strings.TrimSpace(cfg.IssuerURL) == "" || strings.TrimSpace(cfg.ClientID) == "" {
		return nil, errors.New("OIDC issuerUrl and clientId are required")
	}
	if cfg.Sessions == nil || cfg.Identities == nil {
		return nil, errors.New("OIDC session store and identity resolver are required")
	}
	if len(cfg.Scopes) == 0 {
		cfg.Scopes = []string{"openid", "profile", "email"}
	}
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 12 * time.Hour
	}
	if cfg.TransactionTTL <= 0 {
		cfg.TransactionTTL = 10 * time.Minute
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &OIDCAuthenticator{
		cfg: cfg,
		jwks: &JWKSClient{
			IssuerURL:         cfg.IssuerURL,
			AllowLoopbackHTTP: cfg.AllowLoopbackHTTP,
			Client:            cfg.Client,
			Now:               cfg.Now,
		},
	}, nil
}

func (a *OIDCAuthenticator) httpClient() *http.Client {
	if a.cfg.Client != nil {
		return a.cfg.Client
	}
	return &http.Client{Timeout: 10 * time.Second}
}

func (a *OIDCAuthenticator) secureCookies() bool {
	return strings.HasPrefix(strings.ToLower(a.cfg.PublicOrigin), "https://") || !a.cfg.AllowLoopbackHTTP
}

func sanitizeReturnTo(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, "//") || strings.Contains(trimmed, "\\") {
		return "/"
	}
	return trimmed
}

// Handler serves /auth/login, /auth/reconsent, /auth/callback, and /auth/logout.
func (a *OIDCAuthenticator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /auth/login", a.handleLogin(PurposeLogin))
	mux.HandleFunc("GET /auth/reconsent", a.handleLogin(PurposeReconsent))
	mux.HandleFunc("GET /auth/callback", a.handleCallback)
	mux.HandleFunc("POST /auth/logout", a.handleLogout)
	return mux
}

func (a *OIDCAuthenticator) handleLogin(purpose string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		var expectedUser string
		if purpose == PurposeReconsent {
			sess, err := a.sessionFromRequest(r)
			if err != nil {
				http.Error(w, "authentication required", http.StatusUnauthorized)
				return
			}
			expectedUser = sess.UserID
		}
		doc, err := a.jwks.Discovery(r.Context())
		if err != nil || doc.AuthorizationEndpoint == "" {
			http.Error(w, "OIDC discovery unavailable", http.StatusBadGateway)
			return
		}
		state, err := RandomToken(24)
		if err != nil {
			http.Error(w, "entropy error", http.StatusInternalServerError)
			return
		}
		verifier, err := RandomToken(32)
		if err != nil {
			http.Error(w, "entropy error", http.StatusInternalServerError)
			return
		}
		nonce, err := RandomToken(24)
		if err != nil {
			http.Error(w, "entropy error", http.StatusInternalServerError)
			return
		}
		now := a.cfg.Now().UTC()
		tx := AuthTransaction{
			State:          state,
			CodeVerifier:   verifier,
			Nonce:          nonce,
			ReturnTo:       sanitizeReturnTo(r.URL.Query().Get("return_to")),
			Purpose:        purpose,
			ExpectedUserID: expectedUser,
			ExpiresAt:      now.Add(a.cfg.TransactionTTL),
		}
		if err := a.cfg.Sessions.CreateAuthTransaction(r.Context(), tx); err != nil {
			http.Error(w, "could not start sign-in", http.StatusInternalServerError)
			return
		}

		redirectURI := a.cfg.RedirectURL
		if redirectURI == "" && a.cfg.PublicOrigin != "" {
			redirectURI = strings.TrimRight(a.cfg.PublicOrigin, "/") + "/auth/callback"
		}
		q := url.Values{
			"response_type":         {"code"},
			"client_id":             {a.cfg.ClientID},
			"redirect_uri":          {redirectURI},
			"scope":                 {strings.Join(a.cfg.Scopes, " ")},
			"state":                 {state},
			"nonce":                 {nonce},
			"code_challenge":        {PKCEChallenge(verifier)},
			"code_challenge_method": {"S256"},
		}
		if purpose == PurposeReconsent {
			q.Set("prompt", "consent")
		}
		target, err := url.Parse(doc.AuthorizationEndpoint)
		if err != nil {
			http.Error(w, "invalid authorization endpoint", http.StatusBadGateway)
			return
		}
		target.RawQuery = q.Encode()
		http.Redirect(w, r, target.String(), http.StatusFound)
	}
}

func (a *OIDCAuthenticator) handleCallback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	q := r.URL.Query()
	if errCode := q.Get("error"); errCode != "" {
		http.Error(w, "OIDC authorization error: "+errCode, http.StatusUnauthorized)
		return
	}
	code := q.Get("code")
	state := q.Get("state")
	if code == "" || state == "" {
		http.Error(w, "missing code or state", http.StatusBadRequest)
		return
	}
	now := a.cfg.Now().UTC()
	tx, err := a.cfg.Sessions.ConsumeAuthTransaction(r.Context(), state, now)
	if err != nil {
		http.Error(w, "invalid or expired sign-in state", http.StatusUnauthorized)
		return
	}

	tokenEndpoint := a.cfg.TokenEndpoint
	if tokenEndpoint == "" {
		doc, err := a.jwks.Discovery(r.Context())
		if err != nil || doc.TokenEndpoint == "" {
			http.Error(w, "OIDC token endpoint unavailable", http.StatusBadGateway)
			return
		}
		tokenEndpoint = doc.TokenEndpoint
	}
	redirectURI := a.cfg.RedirectURL
	if redirectURI == "" && a.cfg.PublicOrigin != "" {
		redirectURI = strings.TrimRight(a.cfg.PublicOrigin, "/") + "/auth/callback"
	}

	tokResp, err := exchangeAuthCode(r.Context(), a.httpClient(), tokenEndpoint, a.cfg.ClientID, a.cfg.ClientSecret, code, redirectURI, tx.CodeVerifier)
	if err != nil {
		http.Error(w, "OIDC code exchange failed", http.StatusUnauthorized)
		return
	}
	idClaims, err := a.jwks.Verify(r.Context(), tokResp.IDToken, a.cfg.ClientID, tx.Nonce)
	if err != nil {
		http.Error(w, "invalid ID token", http.StatusUnauthorized)
		return
	}

	userID, err := a.cfg.Identities.ResolveIdentity(r.Context(), idClaims.Issuer, idClaims.Subject, idClaims.Email, idClaims.Name)
	if err != nil || userID == "" {
		http.Error(w, "could not resolve identity", http.StatusUnauthorized)
		return
	}
	if tx.Purpose == PurposeReconsent && tx.ExpectedUserID != "" && tx.ExpectedUserID != userID {
		http.Error(w, "re-consent account does not match signed-in user", http.StatusForbidden)
		return
	}

	if a.cfg.Grants != nil && tokResp.AccessToken != "" {
		expiresAt := now.Add(5 * time.Minute)
		if tokResp.ExpiresIn > 0 {
			expiresAt = now.Add(time.Duration(tokResp.ExpiresIn) * time.Second)
		}
		grant := UserGrant{
			UserID:       userID,
			Issuer:       a.cfg.IssuerURL,
			AccessToken:  tokResp.AccessToken,
			RefreshToken: tokResp.RefreshToken,
			Scope:        tokResp.Scope,
			ExpiresAt:    expiresAt,
			AllowRefresh: a.cfg.AllowRefresh && tokResp.RefreshToken != "",
		}
		if err := a.cfg.Grants.PutGrant(r.Context(), grant); err != nil {
			http.Error(w, "could not persist delegated grant", http.StatusInternalServerError)
			return
		}
	}

	sessID, err := RandomToken(32)
	if err != nil {
		http.Error(w, "entropy error", http.StatusInternalServerError)
		return
	}
	csrfTok, err := RandomToken(24)
	if err != nil {
		http.Error(w, "entropy error", http.StatusInternalServerError)
		return
	}
	sess := Session{
		ID:        sessID,
		UserID:    userID,
		Issuer:    idClaims.Issuer,
		Subject:   idClaims.Subject,
		CSRFToken: csrfTok,
		ExpiresAt: now.Add(a.cfg.SessionTTL),
	}
	if err := a.cfg.Sessions.CreateSession(r.Context(), sess); err != nil {
		http.Error(w, "could not create session", http.StatusInternalServerError)
		return
	}

	secure := a.secureCookies()
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    sess.ID,
		Path:     "/",
		HttpOnly: true,
		Secure:   secure,
		SameSite: http.SameSiteLaxMode,
		Expires:  sess.ExpiresAt,
	})
	http.SetCookie(w, &http.Cookie{
		Name:     CSRFCookieName,
		Value:    sess.CSRFToken,
		Path:     "/",
		HttpOnly: false,
		Secure:   secure,
		SameSite: http.SameSiteLaxMode,
		Expires:  sess.ExpiresAt,
	})
	http.Redirect(w, r, tx.ReturnTo, http.StatusFound)
}

func (a *OIDCAuthenticator) handleLogout(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	sess, err := a.sessionFromRequest(r)
	if err == nil {
		hdr := r.Header.Get(CSRFHeaderName)
		if hdr == "" || subtle.ConstantTimeCompare([]byte(hdr), []byte(sess.CSRFToken)) != 1 {
			http.Error(w, "invalid CSRF token", http.StatusForbidden)
			return
		}
		_ = a.cfg.Sessions.DeleteSession(r.Context(), sess.ID)
	}
	secure := a.secureCookies()
	for _, name := range []string{SessionCookieName, CSRFCookieName} {
		http.SetCookie(w, &http.Cookie{
			Name:     name,
			Value:    "",
			Path:     "/",
			HttpOnly: name == SessionCookieName,
			Secure:   secure,
			SameSite: http.SameSiteLaxMode,
			MaxAge:   -1,
		})
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *OIDCAuthenticator) sessionFromRequest(r *http.Request) (Session, error) {
	c, err := r.Cookie(SessionCookieName)
	if err != nil || strings.TrimSpace(c.Value) == "" {
		return Session{}, ErrSessionNotFound
	}
	return a.cfg.Sessions.GetSession(r.Context(), c.Value, a.cfg.Now().UTC())
}

// Identify authenticates either a programmatic OIDC Bearer JWT or a browser
// HttpOnly session cookie (enforcing CSRF header verification on mutations).
func (a *OIDCAuthenticator) Identify(r *http.Request) (string, error) {
	if bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok && strings.TrimSpace(bearer) != "" {
		claims, err := a.jwks.Verify(r.Context(), strings.TrimSpace(bearer), a.cfg.APIAudience, "")
		if err != nil {
			return "", err
		}
		return a.cfg.Identities.ResolveIdentity(r.Context(), claims.Issuer, claims.Subject, claims.Email, claims.Name)
	}
	sess, err := a.sessionFromRequest(r)
	if err != nil {
		return "", err
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		csrf := r.Header.Get(CSRFHeaderName)
		if csrf == "" || subtle.ConstantTimeCompare([]byte(csrf), []byte(sess.CSRFToken)) != 1 {
			return "", errors.New("CSRF token mismatch")
		}
	}
	return sess.UserID, nil
}

type tokenResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int    `json:"expires_in"`
	Scope        string `json:"scope"`
	IDToken      string `json:"id_token"`
	Error        string `json:"error"`
}

func exchangeAuthCode(ctx context.Context, client *http.Client, endpoint, clientID, clientSecret, code, redirectURI, verifier string) (tokenResponse, error) {
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {redirectURI},
		"client_id":     {clientID},
		"code_verifier": {verifier},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return tokenResponse{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if clientSecret != "" {
		req.SetBasicAuth(clientID, clientSecret)
	}
	resp, err := client.Do(req)
	if err != nil {
		return tokenResponse{}, err
	}
	defer resp.Body.Close()
	var body tokenResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil {
		return tokenResponse{}, err
	}
	if resp.StatusCode != http.StatusOK || body.Error != "" || body.IDToken == "" {
		return tokenResponse{}, fmt.Errorf("token endpoint error: status=%d error=%q", resp.StatusCode, body.Error)
	}
	return body, nil
}

// GrantSource resolves a caller's stored delegated grant and refreshes it only
// when permitted by policy, returning remote.ErrReauthorization when interaction is required.
func GrantSource(store GrantStore, jwks *JWKSClient, client *http.Client, issuer, clientID, clientSecret, tokenEndpoint string, nowFn func() time.Time) remote.SubjectGrant {
	if nowFn == nil {
		nowFn = time.Now
	}
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return func(ctx context.Context, caller model.Caller, _ string) (string, error) {
		if store == nil {
			return "", remote.ErrReauthorization
		}
		grant, err := store.GetGrant(ctx, caller.UserID, issuer)
		if err != nil {
			return "", remote.ErrReauthorization
		}
		if !grant.RevokedAt.IsZero() || grant.AccessToken == "" {
			return "", remote.ErrReauthorization
		}
		now := nowFn().UTC()
		if grant.ExpiresAt.IsZero() || now.Before(grant.ExpiresAt.Add(-15*time.Second)) {
			return grant.AccessToken, nil
		}
		if !grant.AllowRefresh || grant.RefreshToken == "" {
			return "", remote.ErrReauthorization
		}
		ep := tokenEndpoint
		if ep == "" && jwks != nil {
			doc, err := jwks.Discovery(ctx)
			if err != nil {
				return "", err
			}
			ep = doc.TokenEndpoint
		}
		if ep == "" {
			return "", remote.ErrReauthorization
		}
		form := url.Values{
			"grant_type":    {"refresh_token"},
			"refresh_token": {grant.RefreshToken},
			"client_id":     {clientID},
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep, strings.NewReader(form.Encode()))
		if err != nil {
			return "", err
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if clientSecret != "" {
			req.SetBasicAuth(clientID, clientSecret)
		}
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		var body tokenResponse
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&body); err != nil {
			return "", remote.ErrReauthorization
		}
		if resp.StatusCode != http.StatusOK || body.AccessToken == "" {
			if body.Error == "invalid_grant" || body.Error == "interaction_required" || resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusUnauthorized {
				_ = store.RevokeGrant(ctx, caller.UserID, issuer, now)
				return "", remote.ErrReauthorization
			}
			return "", fmt.Errorf("refresh token failed with HTTP %d", resp.StatusCode)
		}
		grant.AccessToken = body.AccessToken
		if body.RefreshToken != "" {
			grant.RefreshToken = body.RefreshToken
		}
		if body.ExpiresIn > 0 {
			grant.ExpiresAt = now.Add(time.Duration(body.ExpiresIn) * time.Second)
		}
		if err := store.PutGrant(ctx, grant); err != nil {
			return "", err
		}
		return grant.AccessToken, nil
	}
}
