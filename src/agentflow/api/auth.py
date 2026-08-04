from hmac import compare_digest
from typing import Annotated

from fastapi import Header, HTTPException, Request, status


async def require_api_access(
    request: Request,
    authorization: Annotated[str | None, Header()] = None,
) -> None:
    expected = request.app.state.settings.api_access_token.get_secret_value()
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not token or not compare_digest(token, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Valid Bearer credentials are required",
            headers={"WWW-Authenticate": "Bearer"},
        )
