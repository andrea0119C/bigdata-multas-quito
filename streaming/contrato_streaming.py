"""Única carga del contrato publicado por Dataset; sin duplicar umbrales."""
import json
import math
import re
from datetime import datetime
from pathlib import Path

def cargar(root):
    root = Path(root)
    c = json.loads((root / "dataset/contrato_datos.json").read_text(encoding="utf-8"))
    schema = json.loads((root / "dataset/schema_multas.json").read_text(encoding="utf-8"))
    if c["version_contrato"] != "2.0.0":
        raise ValueError("Versión de contrato incompatible: " + c["version_contrato"])
    cat = c["catalogo_radares"]
    assert len(cat) == 12 and len({r["id_radar"] for r in cat}) == 12
    assert all(sum(r["sector_vial"] == s for r in cat) == 2 for s in c["sectores"])
    return c, schema

def validar_run_id(run_id):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,79}", run_id):
        raise ValueError("run_id inválido: use letras, números, guion o guion bajo")
    return run_id

def motivo_python(e, c, run_id):
    """Referencia independiente para auditar la expresión Spark."""
    v = e.get("velocidad_kmh"); m = e.get("valor_multa_usd")
    radar = {r["id_radar"]: r["sector_vial"] for r in c["catalogo_radares"]}
    s = c["streaming"]; vel = c["velocidad"]; monto = c["monto"]
    if not isinstance(e.get("id_multa"), int) or e["id_multa"] < s["id_evento_min"]:
        return "id_invalido"
    try:
        f = datetime.fromisoformat(e.get("fecha_hora") or "")
        if f.tzinfo is None: return "fecha_invalida"
    except (ValueError, TypeError): return "fecha_invalida"
    if e.get("run_id") != run_id: return "run_invalido"
    if e.get("sector_vial") not in c["sectores"]: return "sector_invalido"
    if e.get("id_radar") not in radar: return "radar_invalido"
    if radar[e["id_radar"]] != e["sector_vial"]: return "radar_sector_incompatible"
    if not re.fullmatch(r"[0-9a-f]{%d}" % c["hash"]["longitud"], e.get("placa_hash") or ""):
        return "hash_invalido"
    if not isinstance(v, (int,float)) or not math.isfinite(v) or v < vel["estacionamiento_kmh"]:
        return "velocidad_invalida"
    if v > vel["maxima_valida_kmh"]: return "error_radar"
    tipo = "exceso" if v > vel["umbral_exceso_kmh"] else "normal"
    regla = s["clasificacion"][tipo]
    if e.get("tipo_infraccion") != regla["tipo_infraccion"]: return "tipo_incompatible"
    if e.get("estado_pago") != regla["estado_pago"]: return "estado_incompatible"
    if tipo == "normal" and m is not None: return "valor_incompatible"
    if tipo == "exceso" and (not isinstance(m,(int,float)) or not math.isfinite(m)
                             or not monto["min_usd"] <= m <= monto["max_usd"]):
        return "valor_invalido"
    return None
