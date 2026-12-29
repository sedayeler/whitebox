from fastapi import HTTPException, Request

from backend.settings import ServerSettings


def require_local_request(request: Request) -> None:
    if request.url.hostname not in ("127.0.0.1", "localhost", "::1"):
        raise HTTPException(status_code=403, detail="Bu işlemin yerel bağlantı üzerinden yapılması gerekir.")
    origin = request.headers.get("Origin")
    if origin is not None and origin not in (
        ServerSettings().frontend_origin,
        f"{request.url.scheme}://{request.url.netloc}",
    ):
        raise HTTPException(status_code=403, detail="Bu kaynaktan yerel API'ye erişilemez.")
