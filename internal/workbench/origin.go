package workbench

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
)

// OriginPolicy validates browser write request Origin headers against either an
// explicit configured public origin or request/proxy headers from trusted proxies.
type OriginPolicy struct {
	PublicOrigin      string
	TrustedProxyCIDRs []string
}

func parsePublicOrigin(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid public origin %q: expected scheme://host[:port]", raw)
	}
	return u, nil
}

// Validate verifies configured public origin and trusted proxy CIDR syntax.
func (p OriginPolicy) Validate() error {
	if p.PublicOrigin != "" {
		if _, err := parsePublicOrigin(p.PublicOrigin); err != nil {
			return err
		}
	}
	for _, raw := range p.TrustedProxyCIDRs {
		if _, err := parseProxyPrefix(raw); err != nil {
			return fmt.Errorf("invalid trusted proxy %q: %w", raw, err)
		}
	}
	return nil
}

func parseProxyPrefix(raw string) (netip.Prefix, error) {
	if strings.Contains(raw, "/") {
		return netip.ParsePrefix(raw)
	}
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		return netip.Prefix{}, err
	}
	return netip.PrefixFrom(addr, addr.BitLen()), nil
}

func (p OriginPolicy) isTrustedProxy(remoteAddr string) bool {
	if len(p.TrustedProxyCIDRs) == 0 || remoteAddr == "" {
		return false
	}
	host := remoteAddr
	if parsedHost, _, err := net.SplitHostPort(remoteAddr); err == nil {
		host = parsedHost
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	addr = addr.Unmap()
	for _, raw := range p.TrustedProxyCIDRs {
		prefix, err := parseProxyPrefix(raw)
		if err != nil {
			continue
		}
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func firstCommaValue(raw string) string {
	if raw == "" {
		return ""
	}
	first, _, _ := strings.Cut(raw, ",")
	return strings.TrimSpace(first)
}

// Allows reports whether the request's write origin passes policy checks.
func (p OriginPolicy) Allows(r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Header.Get("Origin") == "" {
		return true
	}
	origin, err := url.Parse(r.Header.Get("Origin"))
	if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") || origin.Host == "" ||
		origin.User != nil || (origin.Path != "" && origin.Path != "/") || origin.RawQuery != "" || origin.Fragment != "" {
		return false
	}
	if p.PublicOrigin != "" {
		pub, err := parsePublicOrigin(p.PublicOrigin)
		if err != nil {
			return false
		}
		return strings.EqualFold(origin.Scheme, pub.Scheme) && strings.EqualFold(origin.Host, pub.Host)
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	host := r.Host
	if p.isTrustedProxy(r.RemoteAddr) {
		if proto := strings.ToLower(firstCommaValue(r.Header.Get("X-Forwarded-Proto"))); proto == "http" || proto == "https" {
			scheme = proto
		}
		if xfHost := firstCommaValue(r.Header.Get("X-Forwarded-Host")); xfHost != "" {
			host = xfHost
		}
	}
	return strings.EqualFold(origin.Scheme, scheme) && strings.EqualFold(origin.Host, host)
}
