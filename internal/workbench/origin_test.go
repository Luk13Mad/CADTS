package workbench

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestOriginPolicy(t *testing.T) {
	newReq := func(method, host, remoteAddr, origin string, tls bool, xfp, xfh string) *http.Request {
		r := httptest.NewRequest(method, "http://"+host+"/api/v1/projects/local/twins", nil)
		r.Host = host
		r.RemoteAddr = remoteAddr
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		if xfp != "" {
			r.Header.Set("X-Forwarded-Proto", xfp)
		}
		if xfh != "" {
			r.Header.Set("X-Forwarded-Host", xfh)
		}
		return r
	}

	t.Run("GET_and_CLI_requests_allowed", func(t *testing.T) {
		p := OriginPolicy{PublicOrigin: "https://cadts.example.com"}
		if !p.Allows(newReq(http.MethodGet, "127.0.0.1:8080", "127.0.0.1:1234", "https://other.test", false, "", "")) {
			t.Fatal("GET should ignore Origin")
		}
		if !p.Allows(newReq(http.MethodPost, "127.0.0.1:8080", "127.0.0.1:1234", "", false, "", "")) {
			t.Fatal("CLI write without Origin should be allowed")
		}
	})

	t.Run("local_loopback_policy", func(t *testing.T) {
		var p OriginPolicy
		if !p.Allows(newReq(http.MethodPost, "127.0.0.1:8080", "127.0.0.1:4321", "http://127.0.0.1:8080", false, "", "")) {
			t.Fatal("matching loopback HTTP origin should be allowed")
		}
		if p.Allows(newReq(http.MethodPost, "127.0.0.1:8080", "127.0.0.1:4321", "https://127.0.0.1:8080", false, "", "")) {
			t.Fatal("HTTPS origin on plain HTTP server without ingress policy should be rejected")
		}
		if p.Allows(newReq(http.MethodPost, "127.0.0.1:8080", "127.0.0.1:4321", "http://evil.test", false, "", "")) {
			t.Fatal("cross-origin request should be rejected")
		}
	})

	t.Run("configured_public_origin_behind_tls_ingress", func(t *testing.T) {
		p := OriginPolicy{PublicOrigin: "https://cadts.example.com"}
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
		// Plain HTTP pod behind TLS-terminating ingress (r.TLS == nil, r.Host == pod IP)
		if !p.Allows(newReq(http.MethodPost, "10.0.0.12:8080", "10.0.0.2:44321", "https://cadts.example.com", false, "", "")) {
			t.Fatal("matching configured PublicOrigin behind TLS-terminating ingress should be allowed")
		}
		if p.Allows(newReq(http.MethodPost, "10.0.0.12:8080", "10.0.0.2:44321", "http://cadts.example.com", false, "", "")) {
			t.Fatal("scheme mismatch against PublicOrigin should be rejected")
		}
		if p.Allows(newReq(http.MethodPost, "10.0.0.12:8080", "10.0.0.2:44321", "http://10.0.0.12:8080", false, "", "")) {
			t.Fatal("internal pod origin should be rejected when PublicOrigin is set")
		}
	})

	t.Run("trusted_proxy_cidrs", func(t *testing.T) {
		p := OriginPolicy{TrustedProxyCIDRs: []string{"10.20.0.0/16"}}
		if err := p.Validate(); err != nil {
			t.Fatal(err)
		}
		// Trusted proxy forwarding HTTPS -> HTTPS origin matches X-Forwarded-*
		if !p.Allows(newReq(http.MethodPost, "127.0.0.1:8080", "10.20.1.5:39200", "https://app.company.test", false, "https", "app.company.test")) {
			t.Fatal("request from trusted proxy CIDR should honor forwarded proto and host")
		}
		// Untrusted client spoofing X-Forwarded-* headers must be ignored
		if p.Allows(newReq(http.MethodPost, "127.0.0.1:8080", "192.168.1.9:39200", "https://app.company.test", false, "https", "app.company.test")) {
			t.Fatal("spoofed forwarded headers from untrusted IP must be ignored")
		}
	})

	t.Run("validation_rejects_bad_inputs", func(t *testing.T) {
		for _, bad := range []OriginPolicy{
			{PublicOrigin: "https://cadts.example.com/path"},
			{PublicOrigin: "ftp://cadts.example.com"},
			{TrustedProxyCIDRs: []string{"not-a-cidr"}},
		} {
			if err := bad.Validate(); err == nil {
				t.Fatalf("expected error validating %+v", bad)
			}
		}
	})
}
