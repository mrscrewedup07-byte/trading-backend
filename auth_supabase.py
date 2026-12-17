"""
Supabase JWT verification helper for FastAPI.
Supports both Supabase asymmetric JWKS (ES256/RS256) and legacy HS256 secret.
"""

from __future__ import annotations

import os
from functools import lru_cache
from typing import Any

import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jwt import PyJWKClient

SUPABASE_URL = os.getenv("SUPABASE_URL", "").rstrip("/")
SUPABASE_JWT_SECRET = os.getenv("SUPABASE_JWT_SECRET", "").strip()
SUPABASE_AUDIENCE = os.getenv("SUPABASE_AUDIENCE", "authenticated")

security = HTTPBearer(auto_error=False)


@lru_cache(maxsize=1)
def _get_jwks_client() -> PyJWKClient | None:
    if not SUPABASE_URL:
        return None
    return PyJWKClient(f"{SUPABASE_URL}/auth/v1/.well-known/jwks.json")


def verify_supabase_token(token: str) -> dict[str, Any]:
    """Verify a Supabase access_token JWT and return its decoded claims."""
    if not token:
        raise HTTPException(status_code=401, detail="Missing bearer token")

    try:
        header = jwt.get_unverified_header(token)
        alg = header.get("alg", "HS256")

        if alg in ("ES256", "RS256"):
            jwks_client = _get_jwks_client()
            if jwks_client is None:
                raise HTTPException(
                    status_code=500,
                    detail="SUPABASE_URL must be set to verify asymmetric Supabase JWTs",
                )
            signing_key = jwks_client.get_signing_key_from_jwt(token)
            claims = jwt.decode(
                token,
                signing_key.key,
                algorithms=[alg],
                audience=SUPABASE_AUDIENCE,
            )
        else:
            if not SUPABASE_JWT_SECRET:
                raise HTTPException(
                    status_code=500,
                    detail="SUPABASE_JWT_SECRET is not configured",
                )
            claims = jwt.decode(
                token,
                SUPABASE_JWT_SECRET,
                algorithms=["HS256"],
                audience=SUPABASE_AUDIENCE,
            )
        return claims

    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token has expired; please sign in again")
    except jwt.InvalidTokenError as exc:
        raise HTTPException(status_code=401, detail=f"Invalid authentication token: {exc}")


async def require_user(
    creds: HTTPAuthorizationCredentials | None = Depends(security),
) -> dict[str, Any]:
    """FastAPI dependency for protected endpoints."""
    if creds is None or creds.scheme.lower() != "bearer":
        raise HTTPException(status_code=401, detail="Authorization: Bearer <token> header required")
    return verify_supabase_token(creds.credentials)
