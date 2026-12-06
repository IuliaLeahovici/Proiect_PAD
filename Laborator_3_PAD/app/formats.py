import json
import re
import xml.etree.ElementTree as ET
from defusedxml import ElementTree as SafeET
from defusedxml.common import DefusedXmlException
from fastapi import HTTPException
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError
from app.models import Product

SUPPORTED = ("application/json", "application/xml", "text/xml")
MAX_BODY = 16_384

def negotiate(accept):
    """Most specific matching media range wins, including explicit q=0."""
    if not accept or not accept.strip():
        return "application/json"
    ranges = []
    for index, item in enumerate(accept.lower().split(",")):
        parts = [p.strip() for p in item.split(";")]
        media, quality = parts[0], 1.0
        if not re.fullmatch(r"(?:[\w!#$&^_.+-]+|\*)/(?:[\w!#$&^_.+-]+|\*)", media):
            continue
        for parameter in parts[1:]:
            if parameter.startswith("q="):
                try:
                    quality = float(parameter[2:])
                except ValueError:
                    quality = 0
        if not 0 <= quality <= 1:
            quality = 0
        ranges.append((media, quality, index))
    candidates = []
    for preference, candidate in enumerate(SUPPORTED):
        matches = []
        for media, quality, index in ranges:
            if media == candidate:
                matches.append((2, -index, quality))
            elif media == candidate.split("/")[0] + "/*":
                matches.append((1, -index, quality))
            elif media == "*/*":
                matches.append((0, -index, quality))
        if matches:
            specificity, order, quality = max(matches)
            if quality > 0:
                candidates.append((quality, specificity, order, -preference, candidate))
    if not candidates:
        raise HTTPException(406, "Formate disponibile: application/json, application/xml")
    return max(candidates)[-1]

def _xml(parent, value):
    if isinstance(value, dict):
        for key, child in value.items():
            _xml(ET.SubElement(parent, str(key)), child)
    elif isinstance(value, list):
        for child in value:
            _xml(ET.SubElement(parent, "item"), child)
    elif value is not None:
        parent.text = str(value).lower() if isinstance(value, bool) else str(value)

def respond(request, data, status_code=200, headers=None, error=False):
    media = getattr(request.state, "media", "application/json")
    response_headers = {"Vary": "Accept", **(headers or {})}
    if media in ("application/xml", "text/xml"):
        if isinstance(data, list):
            root = ET.Element("products")
            for item in data:
                _xml(ET.SubElement(root, "product"), item)
        else:
            root = ET.Element("error" if error else "product" if "id" in data else "response")
            _xml(root, data)
        return Response(ET.tostring(root, encoding="utf-8", xml_declaration=True),
                        status_code=status_code, media_type=media, headers=response_headers)
    return JSONResponse(data, status_code=status_code, headers=response_headers)

def _json_object(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("Camp JSON duplicat")
        value[key] = item
    return value

async def parse_product(request):
    media = request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
    if media not in SUPPORTED:
        raise HTTPException(415, "Content-Type trebuie sa fie application/json sau application/xml")
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > MAX_BODY:
            raise HTTPException(413, "Corpul cererii depaseste 16 KiB")
    try:
        if media == "application/json":
            data = json.loads(bytes(body), object_pairs_hook=_json_object,
                              parse_constant=lambda value: (_ for _ in ()).throw(ValueError("Numar JSON invalid")))
        else:
            root = SafeET.fromstring(bytes(body), forbid_dtd=True, forbid_entities=True,
                                     forbid_external=True)
            if root.tag != "product" or root.attrib or (root.text or "").strip():
                raise ValueError("Radacina XML trebuie sa fie product, fara atribute")
            data = {}
            for child in root:
                if child.tag not in Product.model_fields or child.tag in data or len(child) or child.attrib or (child.tail or "").strip():
                    raise ValueError("Structura XML invalida")
                data[child.tag] = child.text or ""
            if "quantity" in data:
                if not re.fullmatch(r"[0-9]+", data["quantity"].strip()):
                    raise ValueError("quantity trebuie sa fie un intreg nenegativ")
                data["quantity"] = int(data["quantity"])
        return Product.model_validate(data)
    except DefusedXmlException:
        raise HTTPException(400, "DTD si entitatile XML nu sunt permise") from None
    except (ValueError, TypeError, ET.ParseError, ValidationError):
        raise HTTPException(422, "Produs invalid: name/category obligatorii, quantity intreg nenegativ; fara campuri suplimentare") from None
