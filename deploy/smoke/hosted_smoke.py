#!/usr/bin/env python3
"""Hosted CADTS Kubernetes/deployment application-level smoke fixture."""

import argparse
import json
import sys
import urllib.error
import urllib.request


def fetch(url: str, token: str = "", method: str = "GET", body: dict | None = None):
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    if body is not None:
        req.add_header("Content-Type", "application/json")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, raw
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {url} -> HTTP {err.code}: {raw}") from err


def check_probes(base: str, label: str) -> None:
    for path in ("/healthz", "/readyz", "/metrics"):
        status, _ = fetch(base.rstrip("/") + path)
        if status != 200:
            raise RuntimeError(f"{label} {path} returned HTTP {status}")
        print(f"[ok] {label} {path}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify hosted CADTS API, probes, OpenAPI, and optional provider replicas")
    parser.add_argument("--base-url", required=True, help="CADTS API URL")
    parser.add_argument("--token", default="", help="Bearer OIDC JWT for /api/v1 checks")
    parser.add_argument("--project", default="local", help="Project ID for compile/catalog check")
    parser.add_argument("--provider-health-urls", default="", help="Comma-separated provider base URLs to probe")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    check_probes(base, "api")

    status, spec_raw = fetch(base + "/openapi.json")
    spec = json.loads(spec_raw)
    if status != 200 or not spec.get("openapi", "").startswith("3."):
        raise RuntimeError(f"invalid /openapi.json response: status={status}")
    print("[ok] /openapi.json", spec["openapi"])

    status, llms = fetch(base + "/llms.txt")
    if status != 200 or "/api/v1/catalog" not in llms:
        raise RuntimeError("invalid /llms.txt response")
    print("[ok] /llms.txt")

    if args.provider_health_urls:
        for i, purl in enumerate(filter(None, (p.strip() for p in args.provider_health_urls.split(","))), start=1):
            check_probes(purl, f"provider-{i}")

    if args.token:
        _, sess_raw = fetch(base + "/api/v1/session", token=args.token)
        sess = json.loads(sess_raw)
        print("[ok] authenticated session user=", sess.get("User"))
        _, cat_raw = fetch(base + "/api/v1/catalog", token=args.token)
        cat = json.loads(cat_raw)
        print("[ok] catalog models=", len(cat.get("models", {})))
        compile_payload = {
            "version": "v1",
            "stages": [
                {
                    "id": "s",
                    "inputs": ["x"],
                    "outputs": ["y"],
                    "models": [
                        {"id": "m", "modelRef": "linear/v1", "inputs": {"x": "x"}, "outputs": {"y": "y"}}
                    ],
                }
            ],
            "externalInputs": {"x": [{"stage": "s", "port": "x"}]},
        }
        _, comp_raw = fetch(
            f"{base}/api/v1/projects/{args.project}/compile",
            token=args.token,
            method="POST",
            body=compile_payload,
        )
        comp = json.loads(comp_raw)
        print("[ok] compile digest=", comp.get("digest"))

    return 0


if __name__ == "__main__":
    sys.exit(main())
