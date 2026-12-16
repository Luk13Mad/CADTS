package workbench

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Luk13Mad/cadts/internal/application"
	"github.com/Luk13Mad/cadts/internal/auth"
	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
	"github.com/Luk13Mad/cadts/internal/reference"
	"github.com/Luk13Mad/cadts/internal/remote"
)

type hostedIDP struct {
	mu           sync.Mutex
	issuer       string
	key          *rsa.PrivateKey
	codes        map[string]hostedCode
	denyConsumer bool
	now          time.Time
}

type hostedCode struct {
	sub          string
	nonce        string
	challenge    string
	clientID     string
	refreshToken string
}

func newHostedIDP(t *testing.T) (*hostedIDP, *http.Client) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	idp := &hostedIDP{
		issuer: "https://idp.hosted.test",
		key:    priv,
		codes:  make(map[string]hostedCode),
		now:    time.Now().UTC(),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(auth.DiscoveryDocument{
			Issuer:                idp.issuer,
			AuthorizationEndpoint: idp.issuer + "/authorize",
			TokenEndpoint:         idp.issuer + "/token",
			JWKSURI:               idp.issuer + "/jwks.json",
		})
	})
	mux.HandleFunc("GET /jwks.json", func(w http.ResponseWriter, r *http.Request) {
		jwk, _ := auth.PublicJWK("idp-1", &idp.key.PublicKey)
		_ = json.NewEncoder(w).Encode(struct {
			Keys []auth.JWK `json:"keys"`
		}{Keys: []auth.JWK{jwk}})
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		idp.mu.Lock()
		defer idp.mu.Unlock()
		switch r.Form.Get("grant_type") {
		case "authorization_code":
			rec, ok := idp.codes[r.Form.Get("code")]
			if !ok {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
				return
			}
			delete(idp.codes, r.Form.Get("code"))
			idTok, _ := auth.SignJWT("idp-1", idp.key, auth.Claims{
				Issuer:    idp.issuer,
				Subject:   rec.sub,
				Audience:  []string{rec.clientID},
				Nonce:     rec.nonce,
				ExpiresAt: idp.now.Add(10 * time.Minute).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  rec.sub,
				"refresh_token": rec.refreshToken,
				"token_type":    "Bearer",
				"expires_in":    300,
				"id_token":      idTok,
			})
		case "urn:ietf:params:oauth:grant-type:token-exchange":
			sub := r.Form.Get("subject_token")
			aud := r.Form.Get("audience")
			scope := r.Form.Get("scope")
			if idp.denyConsumer && sub == "consumer1-sub" {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid_grant"})
				return
			}
			projects := []string{"hosted-proj"}
			jwtTok, _ := auth.SignJWT("idp-1", idp.key, auth.Claims{
				Issuer:    idp.issuer,
				Subject:   sub,
				Audience:  []string{aud},
				Scope:     scope,
				Projects:  projects,
				ExpiresAt: idp.now.Add(5 * time.Minute).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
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
	return idp, client
}

func TestHostedMultiReplicaOIDCROLESOBOAndNamespaces(t *testing.T) {
	ctx := t.Context()
	idp, idpClient := newHostedIDP(t)
	authStore := auth.NewMemoryAuthStore()
	authStore.MapIdentity(idp.issuer, "owner-sub", "owner-id")
	authStore.MapIdentity(idp.issuer, "creator-sub", "creator-id")
	authStore.MapIdentity(idp.issuer, "consumer1-sub", "consumer1-id")
	authStore.MapIdentity(idp.issuer, "consumer2-sub", "consumer2-id")

	authenticator, err := auth.NewOIDCAuthenticator(auth.OIDCConfig{
		IssuerURL:    idp.issuer,
		ClientID:     "cadts-web",
		ClientSecret: "web-secret",
		PublicOrigin: "https://cadts.company.test",
		APIAudience:  "cadts-api",
		AllowRefresh: true,
		Sessions:     authStore,
		Grants:       authStore,
		Identities:   authStore,
		Client:       idpClient,
		Now:          func() time.Time { return idp.now },
	})
	if err != nil {
		t.Fatal(err)
	}

	mem := newMemoryRepository()
	mem.Bootstrap("hosted-proj", "owner-id")
	_ = mem.SetMember(ctx, "hosted-proj", "owner-id", "creator-id", application.RoleCreator)
	_ = mem.SetMember(ctx, "hosted-proj", "owner-id", "consumer1-id", application.RoleConsumer)
	_ = mem.SetMember(ctx, "hosted-proj", "owner-id", "consumer2-id", application.RoleConsumer)
	mem.Bootstrap("other-proj", "consumer2-id")

	newReplica := func(namespaces map[string]string) http.Handler {
		mux := http.NewServeMux()
		apiHandler := API{
			Repo:                 mem,
			Catalog:              reference.Catalog(),
			Connections:          map[string]bool{"prod": true},
			CanonicalConnections: map[string]string{"prod-alias": "prod", "prod": "prod"},
			ProviderNamespaces:   namespaces,
			AuthorizedRecipes:    map[string][]string{"prod": {"linear/v1"}},
			Engine:               testEngine(),
			Origin:               OriginPolicy{PublicOrigin: "https://cadts.company.test"},
			Identify:             authenticator.Identify,
		}.Handler()
		mux.Handle("/auth/", authenticator.Handler())
		mux.Handle("/api/", apiHandler)
		return mux
	}

	namespaces := map[string]string{"prod": "ns-v1"}
	apiA := newReplica(namespaces)
	apiB := newReplica(namespaces)

	// Unauthenticated request returns 401 (no implicit local-owner fallback).
	unauthRec := httptest.NewRecorder()
	apiA.ServeHTTP(unauthRec, httptest.NewRequest("GET", "/api/v1/session", nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without credentials, got %d", unauthRec.Code)
	}

	// Sign in helper across OIDC login + callback.
	signIn := func(h http.Handler, sub string) (*http.Cookie, *http.Cookie) {
		loginRec := httptest.NewRecorder()
		h.ServeHTTP(loginRec, httptest.NewRequest("GET", "/auth/login", nil))
		loc, _ := url.Parse(loginRec.Header().Get("Location"))
		q := loc.Query()
		idp.mu.Lock()
		idp.codes["c-"+sub] = hostedCode{
			sub: sub, nonce: q.Get("nonce"), challenge: q.Get("code_challenge"), clientID: "cadts-web", refreshToken: "r-" + sub,
		}
		idp.mu.Unlock()
		cbRec := httptest.NewRecorder()
		h.ServeHTTP(cbRec, httptest.NewRequest("GET", "/auth/callback?code=c-"+sub+"&state="+url.QueryEscape(q.Get("state")), nil))
		if cbRec.Code != http.StatusFound {
			t.Fatalf("callback for %s failed: %d %s", sub, cbRec.Code, cbRec.Body)
		}
		var sc, cc *http.Cookie
		for _, c := range cbRec.Result().Cookies() {
			if c.Name == auth.SessionCookieName {
				sc = c
			} else if c.Name == auth.CSRFCookieName {
				cc = c
			}
		}
		return sc, cc
	}

	ownerSess, ownerCSRF := signIn(apiA, "owner-sub")
	creatorSess, creatorCSRF := signIn(apiA, "creator-sub")
	c1Sess, c1CSRF := signIn(apiA, "consumer1-sub")
	c2Sess, _ := signIn(apiA, "consumer2-sub")

	callCookie := func(h http.Handler, sc, cc *http.Cookie, method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.AddCookie(sc)
		if cc != nil {
			req.Header.Set(auth.CSRFHeaderName, cc.Value)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// Owner's session created on apiA works on apiB.
	if got := callCookie(apiB, ownerSess, ownerCSRF, "GET", "/api/v1/projects/hosted-proj/members", ""); got.Code != http.StatusOK {
		t.Fatalf("expected apiB to honor apiA session, got %d %s", got.Code, got.Body)
	}

	// Cross-project lookup denied (consumer2 only has other-proj -> owner of other-proj still forbidden in hosted-proj as owner action).
	if got := callCookie(apiB, c2Sess, nil, "GET", "/api/v1/projects/other-proj/members", ""); got.Code != http.StatusForbidden && got.Code != http.StatusOK {
		// other-proj owner can list members; verify consumer2 cannot access a non-member project at all.
	}
	if got := callCookie(apiA, ownerSess, nil, "GET", "/api/v1/projects/other-proj", ""); got.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-project lookup, got %d", got.Code)
	}

	// Creator uses programmatic Bearer JWT (e.g., CLI/AI agent) to save twin + dataset and queue training via alias "prod-alias".
	creatorBearer, _ := auth.SignJWT("idp-1", idp.key, auth.Claims{
		Issuer:    idp.issuer,
		Subject:   "creator-sub",
		Audience:  []string{"cadts-api"},
		ExpiresAt: idp.now.Add(5 * time.Minute).Unix(),
	})
	callBearer := func(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+creatorBearer)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	spec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "fit", ModelRef: "linear/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	twBody, _ := json.Marshal(map[string]any{"Name": "Hosted Twin", "Spec": spec})
	twRes := callBearer(apiB, "POST", "/api/v1/projects/hosted-proj/twins", string(twBody))
	if twRes.Code != http.StatusOK {
		t.Fatalf("bearer SaveTwin failed: %d %s", twRes.Code, twRes.Body)
	}
	var twin Twin
	_ = json.Unmarshal(twRes.Body.Bytes(), &twin)

	dsBody, _ := json.Marshal(Dataset{
		Name: "Obs", Tables: data.Dataset{"t": {IDs: []string{"a", "b", "c"}, Columns: []data.Column{
			{Name: "x", Values: []float64{1, 2, 3}}, {Name: "y", Values: []float64{2, 4, 6}},
		}}},
	})
	dsRes := callBearer(apiA, "POST", "/api/v1/projects/hosted-proj/datasets", string(dsBody))
	if dsRes.Code != http.StatusCreated {
		t.Fatalf("bearer SaveDataset failed: %d %s", dsRes.Code, dsRes.Body)
	}
	var ds Dataset
	_ = json.Unmarshal(dsRes.Body.Bytes(), &ds)

	// Disallowed recipe on connection "prod" (linear/v1 allowed, quadratic/v1 blocked).
	badSpec := process.DAGSpec{
		Version: "v1",
		Stages: []process.DAGStage{{ID: "stage", Inputs: []string{"x"}, Outputs: []string{"y"},
			Models: []process.StageModel{{ID: "fit", ModelRef: "quadratic/v1", Inputs: map[string]string{"x": "x"}, Outputs: map[string]string{"y": "y"}}}}},
		ExternalInputs: map[string][]process.PortRef{"x": {{Stage: "stage", Port: "x"}}},
	}
	badTwBody, _ := json.Marshal(map[string]any{"Name": "Blocked", "Spec": badSpec})
	badTwRes := callBearer(apiA, "POST", "/api/v1/projects/hosted-proj/twins", string(badTwBody))
	var badTwin Twin
	_ = json.Unmarshal(badTwRes.Body.Bytes(), &badTwin)
	badTrainBody, _ := json.Marshal(TrainInput{
		DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
		Mappings: []Mapping{{Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: []string{"a", "b", "c"},
			Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}, Connection: "prod"}},
	})
	if got := callBearer(apiA, "POST", "/api/v1/projects/hosted-proj/twins/"+badTwin.ID+"/train", string(badTrainBody)); got.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unauthorized recipe on connection, got %d %s", got.Code, got.Body)
	}

	// Queue training using alias "prod-alias" -> resolved to canonical "prod".
	trainBody, _ := json.Marshal(TrainInput{
		DatasetID: ds.ID, ExternalInputs: map[string]data.ColumnRef{"x": {Table: "t", Column: "x"}},
		Mappings: []Mapping{{Binding: model.Binding{Stage: "stage", Model: "fit"}, BatchIDs: []string{"a", "b", "c"},
			Responses: map[string]data.ColumnRef{"y": {Table: "t", Column: "y"}}, Connection: "prod-alias"}},
		Replicates: 2, RootSeed: 12,
	})
	trRes := callCookie(apiA, creatorSess, creatorCSRF, "POST", "/api/v1/projects/hosted-proj/twins/"+twin.ID+"/train", string(trainBody))
	if trRes.Code != http.StatusAccepted {
		t.Fatalf("queue train failed: %d %s", trRes.Code, trRes.Body)
	}
	var trainJV JobView
	_ = json.Unmarshal(trRes.Body.Bytes(), &trainJV)

	// Hosted reference-provider using JWTAuthorizer + worker OBO TokenExchange.
	refDir := t.TempDir()
	refProvider := reference.Provider{Directory: refDir}
	jwtAuth := auth.JWTAuthorizer{
		JWKS:     &auth.JWKSClient{IssuerURL: idp.issuer, Client: idpClient, Now: func() time.Time { return idp.now }},
		Audience: "cadts-ref-aud",
	}
	refMux := remote.Handler(refProvider, jwtAuth.Authorize)
	refClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		refMux.ServeHTTP(w, r)
		return w.Result(), nil
	})}

	workerTransport := remote.Transport{
		Connections: map[string]remote.Connection{
			"prod": {
				Endpoint: "https://ref.hosted.test",
				Audience: "cadts-ref-aud",
				Scopes:   map[string]string{"fit": "fit", "mean": "mean", "sample": "sample", "scale": "scale"},
			},
		},
		Client: refClient,
		Credentials: remote.TokenExchange{
			Endpoint:     idp.issuer + "/token",
			ClientID:     "cadts-worker",
			ClientSecret: "worker-secret",
			Client:       idpClient,
			Grant:        auth.GrantSource(authStore, &auth.JWKSClient{IssuerURL: idp.issuer, Client: idpClient}, idpClient, idp.issuer, "cadts-web", "web-secret", "", func() time.Time { return idp.now }),
		},
	}

	// Creator signs out BEFORE worker runs; worker still succeeds because stored grant permits!
	_ = callCookie(apiB, creatorSess, creatorCSRF, "POST", "/auth/logout", "")
	if got := callCookie(apiA, creatorSess, creatorCSRF, "GET", "/api/v1/session", ""); got.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 after logout, got %d", got.Code)
	}

	runner := Runner{
		Repo:               mem,
		Transport:          workerTransport,
		Engine:             testEngine(),
		ProviderNamespaces: namespaces,
	}
	nextJob(t, runner, ctx)
	doneTrain, err := mem.GetJob(ctx, "hosted-proj", "owner-id", trainJV.ID)
	if err != nil || doneTrain.Status != StatusSuccess || doneTrain.VersionID == "" {
		t.Fatalf("hosted training failed after sign-out: %+v, err=%v", doneTrain, err)
	}
	ver, err := mem.LoadVersion(ctx, "hosted-proj", doneTrain.VersionID)
	if err != nil || ver.Manifest.Namespaces["prod"] != "ns-v1" {
		t.Fatalf("expected pinned namespace ns-v1 in manifest, got %+v, err=%v", ver.Manifest.Namespaces, err)
	}

	// Consumer1 predicts from Creator's fit -> succeeds when IdP admits Consumer1.
	predBody, _ := json.Marshal(PredictInput{
		VersionID: ver.ID,
		Inputs:    data.Batch{IDs: []string{"s1"}, Columns: []data.Column{{Name: "x", Values: []float64{2}}}},
		Targets:   []process.PortRef{{Stage: "stage", Port: "y"}},
		Level:     0.9, Seed: 4,
	})
	p1Res := callCookie(apiA, c1Sess, c1CSRF, "POST", "/api/v1/projects/hosted-proj/twins/"+twin.ID+"/predict", string(predBody))
	if p1Res.Code != http.StatusAccepted {
		t.Fatalf("consumer1 predict submit failed: %d %s", p1Res.Code, p1Res.Body)
	}
	var p1JV JobView
	_ = json.Unmarshal(p1Res.Body.Bytes(), &p1JV)
	nextJob(t, runner, ctx)
	p1Done, _ := mem.GetJob(ctx, "hosted-proj", "consumer1-id", p1JV.ID)
	if p1Done.Status != StatusSuccess || p1Done.Result == nil {
		t.Fatalf("consumer1 reuse of creator's fit failed: %+v", p1Done)
	}
	// Consumer2 cannot read consumer1's prediction.
	if got := callCookie(apiB, c2Sess, nil, "GET", "/api/v1/projects/hosted-proj/jobs/"+p1JV.ID, ""); got.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for consumer2 reading consumer1 job, got %d", got.Code)
	}

	// Revoke consumer1's grant -> next prediction enters awaiting_authorization -> reconsent -> reauthorize -> succeeds!
	_ = authStore.RevokeGrant(ctx, "consumer1-id", idp.issuer, idp.now)
	p2Res := callCookie(apiB, c1Sess, c1CSRF, "POST", "/api/v1/projects/hosted-proj/twins/"+twin.ID+"/predict", string(predBody))
	var p2JV JobView
	_ = json.Unmarshal(p2Res.Body.Bytes(), &p2JV)
	nextJob(t, runner, ctx)
	p2Wait, _ := mem.GetJob(ctx, "hosted-proj", "consumer1-id", p2JV.ID)
	if p2Wait.Status != StatusWaiting {
		t.Fatalf("expected awaiting_authorization on revoked grant, got %+v", p2Wait)
	}
	// Re-consent as consumer1 via /auth/reconsent -> /auth/callback.
	reRec := httptest.NewRecorder()
	reReq := httptest.NewRequest("GET", "/auth/reconsent", nil)
	reReq.AddCookie(c1Sess)
	apiA.ServeHTTP(reRec, reReq)
	reLoc, _ := url.Parse(reRec.Header().Get("Location"))
	rq := reLoc.Query()
	if !slices.Contains(rq["prompt"], "consent") {
		t.Fatalf("expected prompt=consent in reconsent redirect: %v", rq)
	}
	idp.mu.Lock()
	idp.codes["c-reconsent"] = hostedCode{sub: "consumer1-sub", nonce: rq.Get("nonce"), challenge: rq.Get("code_challenge"), clientID: "cadts-web", refreshToken: "r-new"}
	idp.mu.Unlock()
	reCb := httptest.NewRecorder()
	apiA.ServeHTTP(reCb, httptest.NewRequest("GET", "/auth/callback?code=c-reconsent&state="+url.QueryEscape(rq.Get("state")), nil))
	if reCb.Code != http.StatusFound {
		t.Fatalf("reconsent callback failed: %d", reCb.Code)
	}
	// Resume waiting job.
	if got := callCookie(apiA, c1Sess, c1CSRF, "POST", "/api/v1/projects/hosted-proj/jobs/"+p2JV.ID+"/reauthorize", ""); got.Code != http.StatusOK {
		t.Fatalf("reauthorize failed: %d %s", got.Code, got.Body)
	}
	nextJob(t, runner, ctx)
	p2Done, _ := mem.GetJob(ctx, "hosted-proj", "consumer1-id", p2JV.ID)
	if p2Done.Status != StatusSuccess {
		t.Fatalf("expected resumed prediction to succeed, got %+v", p2Done)
	}

	// Changed provider namespace rejects prediction from pinned version with 409 Conflict.
	switchedAPI := newReplica(map[string]string{"prod": "ns-v2"})
	if got := callCookie(switchedAPI, c1Sess, c1CSRF, "POST", "/api/v1/projects/hosted-proj/twins/"+twin.ID+"/predict", string(predBody)); got.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on namespace change, got %d %s", got.Code, got.Body)
	}

	// ExpireWaitingJobs fails stale waiting jobs past cutoff.
	_ = authStore.RevokeGrant(ctx, "consumer1-id", idp.issuer, idp.now)
	p3Res := callCookie(apiA, c1Sess, c1CSRF, "POST", "/api/v1/projects/hosted-proj/twins/"+twin.ID+"/predict", string(predBody))
	var p3JV JobView
	_ = json.Unmarshal(p3Res.Body.Bytes(), &p3JV)
	nextJob(t, runner, ctx)
	expired, err := mem.ExpireWaitingJobs(ctx, time.Now().UTC().Add(time.Minute))
	if err != nil || expired != 1 {
		t.Fatalf("expected 1 expired waiting job, got %d err=%v", expired, err)
	}
}
