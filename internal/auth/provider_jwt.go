package auth

import (
	"net/http"
	"strings"

	"github.com/Luk13Mad/cadts/internal/model"
)

// JWTAuthorizer enforces OIDC/JWT bearer authorization (aud, scope, sub, and
// optional project admission claims) for the hosted reference provider.
type JWTAuthorizer struct {
	JWKS          *JWKSClient
	Audience      string
	RequiredScope map[string]string
}

// Authorize validates r's Bearer JWT against opScope and caller.ProjectID.
func (a JWTAuthorizer) Authorize(r *http.Request, caller model.Caller) bool {
	if a.JWKS == nil {
		return false
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || strings.TrimSpace(token) == "" {
		return false
	}
	claims, err := a.JWKS.Verify(r.Context(), strings.TrimSpace(token), a.Audience, "")
	if err != nil {
		return false
	}
	if !claims.AllowsProject(caller.ProjectID) {
		return false
	}
	op := strings.TrimPrefix(r.URL.Path, "/v1/")
	reqScope := op
	if mapped, exists := a.RequiredScope[op]; exists {
		reqScope = mapped
	}
	return claims.HasScope(reqScope)
}
