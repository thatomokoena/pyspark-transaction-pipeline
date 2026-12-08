"""List MinIO buckets (Phase 1 gate). Fail-fast if MINIO_* env is missing."""

from __future__ import annotations

import os
import sys
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET


def _require(name: str) -> str:
    value = os.environ.get(name)
    if value is None or not str(value).strip():
        raise SystemExit(f"{name} is required")
    return str(value).strip()


def main() -> int:
    endpoint = _require("MINIO_ENDPOINT").rstrip("/")
    access = _require("MINIO_ACCESS_KEY")
    secret = _require("MINIO_SECRET_KEY")
    # Bitnami creates buckets at start; use AWS SigV4 via awscli if present, else raw ListBuckets
    # with the minio SDK is nicer — fall back to a tiny signed-free path using curl-style
    # anonymous health then docker-side boto. Prefer urllib + AWS Signature is heavy;
    # use the JVM-free approach: shell out is forbidden. Install-free: parse via mc in make.
    # Here we use the S3 ListBuckets XML API with path-style and AWS Signature Version 4
    # implemented minimally via hmac (stdlib only).
    import datetime
    import hashlib
    import hmac

    host = endpoint.replace("http://", "").replace("https://", "")
    method = "GET"
    service = "s3"
    region = "us-east-1"
    t = datetime.datetime.utcnow()
    amz_date = t.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = t.strftime("%Y%m%d")
    canonical_uri = "/"
    canonical_querystring = ""
    payload_hash = hashlib.sha256(b"").hexdigest()
    canonical_headers = f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        [
            method,
            canonical_uri,
            canonical_querystring,
            canonical_headers,
            signed_headers,
            payload_hash,
        ]
    )
    algorithm = "AWS4-HMAC-SHA256"
    credential_scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        [
            algorithm,
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode()).hexdigest(),
        ]
    )

    def _sign(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

    k_date = _sign(("AWS4" + secret).encode("utf-8"), date_stamp)
    k_region = _sign(k_date, region)
    k_service = _sign(k_region, service)
    k_signing = _sign(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    authorization = (
        f"{algorithm} Credential={access}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    req = urllib.request.Request(
        f"{endpoint}/",
        headers={
            "Host": host,
            "x-amz-date": amz_date,
            "x-amz-content-sha256": payload_hash,
            "Authorization": authorization,
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = resp.read()
    except urllib.error.URLError as exc:
        print(f"FAILED to list buckets: {exc}", file=sys.stderr)
        return 1

    root = ET.fromstring(body)
    ns = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}
    names = [n.text for n in root.findall(".//s3:Bucket/s3:Name", ns) if n.text]
    if not names:
        # Some MinIO builds omit xmlns
        names = [n.text for n in root.findall(".//Name") if n.text and n.text not in ("",)]
        names = [n for n in names if n and "/" not in n]
    print("buckets:", ",".join(sorted(names)))
    required = {"bronze", "silver", "gold"}
    missing = required - set(names)
    if missing:
        print(f"MISSING buckets: {sorted(missing)}", file=sys.stderr)
        return 1
    print("PHASE1_GATE PASS: bronze,silver,gold present")
    return 0


if __name__ == "__main__":
    sys.exit(main())
