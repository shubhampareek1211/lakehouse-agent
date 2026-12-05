"""Lakehouse Agent web app. For now: /health and the MCP server at /mcp (bearer token). UI and runs come in M2."""
import hmac
import logging
import os
import sys

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

import config
from mcp_server.server import mcp_app

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(message)s")

app = FastAPI(title="Lakehouse Agent", lifespan=mcp_app.lifespan)
app.mount("/mcp", mcp_app)


@app.middleware("http")
async def mcp_auth(request: Request, call_next):
    """/mcp needs `Authorization: Bearer <MCP_TOKEN>` (the tools can write to the sandbox and run the dev pipeline).
    Also serve /mcp without the trailing slash: MCP clients don't follow a redirect on POST."""
    path = request.scope["path"]
    if path == "/mcp" or path.startswith("/mcp/"):
        sent = request.headers.get("authorization", "")
        if not config.MCP_TOKEN or not hmac.compare_digest(sent, f"Bearer {config.MCP_TOKEN}"):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        if path == "/mcp":
            request.scope["path"] = "/mcp/"
            request.scope["raw_path"] = b"/mcp/"
    return await call_next(request)


@app.get("/health")  # Cloud Run reserves paths ending in "z" (Pulse learned this with /healthz)
async def health() -> dict:
    return {"ok": True}


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8080)), proxy_headers=True,
                forwarded_allow_ips="*")
