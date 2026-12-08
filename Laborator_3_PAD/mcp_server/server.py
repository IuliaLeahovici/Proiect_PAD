import os
import json
import asyncio
import httpx

from mcp.server import Server, ServerRequestContext
from mcp.server.stdio import stdio_server
from mcp.types import (
    CallToolRequestParams,
    CallToolResult,
    ListToolsResult,
    PaginatedRequestParams,
    TextContent,
    Tool,
)

# Adresa publică a API-ului pe care îl expunem prin MCP (poate fi api1, api2, api3 sau gateway)
BASE_URL = os.environ.get(
    "API_BASE_URL",
    "https://api1.salmonforest-e4b4b0e4.westeurope.azurecontainerapps.io",
)

# Memorează, pentru fiecare tool generat, cum se traduce apelul in cerere HTTP reala
_tools_meta = {}


def _sanitize_name(raw: str) -> str:
    return (
        raw.replace("/", "_")
        .replace("{", "")
        .replace("}", "")
        .strip("_")
        or "root"
    )


def _build_tools_from_openapi(spec: dict):
    tools = []
    _tools_meta.clear()

    for path, path_item in spec.get("paths", {}).items():
        for method, operation in path_item.items():
            if method.upper() not in ("GET", "POST", "PUT", "DELETE", "PATCH"):
                continue

            op_id = operation.get("operationId") or f"{method}_{path}"
            name = _sanitize_name(op_id)
            description = (
                operation.get("summary")
                or operation.get("description")
                or f"{method.upper()} {path}"
            )

            properties = {}
            required = []
            param_meta = []

            for p in operation.get("parameters", []):
                pname = p["name"]
                p_in = p.get("in", "query")
                schema = dict(p.get("schema", {"type": "string"}))
                schema["description"] = p.get("description", "")
                properties[pname] = schema
                if p.get("required"):
                    required.append(pname)
                param_meta.append({"name": pname, "in": p_in})

            body_field = None
            request_body = operation.get("requestBody")
            if request_body:
                content = request_body.get("content", {})
                json_schema = content.get("application/json", {}).get("schema")
                if json_schema:
                    properties["body"] = dict(json_schema)
                    properties["body"]["description"] = "JSON request body"
                    if request_body.get("required"):
                        required.append("body")
                    body_field = "body"

            input_schema = {
                "type": "object",
                "properties": properties,
                "required": required,
            }

            tools.append(
                Tool(name=name, description=description, input_schema=input_schema)
            )
            _tools_meta[name] = {
                "method": method.upper(),
                "path": path,
                "params": param_meta,
                "body_field": body_field,
            }

    return tools


async def _fetch_openapi_spec() -> dict:
    async with httpx.AsyncClient() as client:
        resp = await client.get(f"{BASE_URL}/openapi.json", timeout=10)
        resp.raise_for_status()
        return resp.json()


# In mcp 2.x handler-ele primesc (ctx, params) si se inregistreaza in constructorul Server
async def list_tools(
    ctx: ServerRequestContext, params: PaginatedRequestParams | None
) -> ListToolsResult:
    spec = await _fetch_openapi_spec()
    return ListToolsResult(tools=_build_tools_from_openapi(spec))


async def call_tool(
    ctx: ServerRequestContext, params: CallToolRequestParams
) -> CallToolResult:
    name = params.name
    if name not in _tools_meta:
        spec = await _fetch_openapi_spec()
        _build_tools_from_openapi(spec)

    if name not in _tools_meta:
        return CallToolResult(
            content=[TextContent(type="text", text=f"Unknown tool: {name}")],
            is_error=True,
        )

    meta = _tools_meta[name]
    path = meta["path"]
    query = {}
    args = dict(params.arguments or {})

    for p in meta["params"]:
        pname = p["name"]
        if pname in args:
            val = args.pop(pname)
            if p["in"] == "path":
                path = path.replace("{" + pname + "}", str(val))
            elif p["in"] == "query":
                query[pname] = val

    body = None
    if meta.get("body_field") and meta["body_field"] in args:
        body = args.pop(meta["body_field"])

    url = f"{BASE_URL}{path}"
    async with httpx.AsyncClient() as client:
        resp = await client.request(
            meta["method"], url, params=query, json=body, timeout=30
        )

    try:
        data = resp.json()
        text = json.dumps(data, indent=2, ensure_ascii=False)
    except ValueError:
        text = resp.text

    return CallToolResult(
        content=[TextContent(type="text", text=f"HTTP {resp.status_code}\n{text}")]
    )


app = Server(
    "pad-food-api-mcp",
    on_list_tools=list_tools,
    on_call_tool=call_tool,
)


async def main():
    async with stdio_server() as (read_stream, write_stream):
        await app.run(read_stream, write_stream, app.create_initialization_options())


if __name__ == "__main__":
    asyncio.run(main())
