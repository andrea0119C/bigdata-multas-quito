"""Productor sintético: 12 archivos JSONL de 500 eventos cada 2 segundos."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import hashlib
import json
import os
import random
import time
import threading

SECTORES = ["Simón Bolívar", "Ruta Viva", "Mariscal Sucre",
            "Guayasamín", "10 de Agosto", "Maldonado"]
TIPOS = ["Exceso Velocidad", "Pico y Placa", "Semáforo Rojo", "Estacionamiento"]
ESTADOS = ["Pagada", "Pendiente", "Impugnada", "Anulada"]
ULTIMO_ID_HISTORICO = 5_000_000
detener_productor = threading.Event()


def ahora():
    return datetime.now(timezone.utc)


def generar_evento(id_multa, rng, fecha=None, velocidad=None, sector=None):
    if velocidad is None:
        velocidad = round(rng.uniform(30, 140), 2)
        if rng.random() < .01:
            velocidad = round(rng.uniform(251, 320), 2)
    vehiculo = rng.randint(1, 100_000)
    return {
        "id_multa": id_multa,
        "placa_hash": hashlib.sha256(
            f"vehiculo_sintetico_{vehiculo}".encode("utf-8")).hexdigest()[:16],
        "fecha_hora": (fecha or ahora()).isoformat(timespec="milliseconds"),
        "sector_vial": sector if sector is not None else rng.choice(SECTORES),
        "tipo_infraccion": "Exceso Velocidad",
        "velocidad_kmh": velocidad,
        "valor_multa_usd": None if rng.random() < .05 else round(rng.uniform(46, 460), 2),
        "estado_pago": rng.choice(ESTADOS),
    }


def escribir_lote(inbox, nombre, eventos):
    """Archivo temporal oculto, flush/fsync y renombrado atómico en el mismo FS."""
    inbox = Path(inbox)
    inbox.mkdir(parents=True, exist_ok=True)
    destino = inbox / f"{nombre}.json"
    temporal = inbox / f".{nombre}.tmp"
    if destino.exists():
        raise FileExistsError(destino)
    with temporal.open("w", encoding="utf-8") as f:
        for evento in eventos:
            f.write(json.dumps(evento, ensure_ascii=False, allow_nan=False) + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.rename(temporal, destino)
    return destino


def siguiente_id(inbox):
    mayor = ULTIMO_ID_HISTORICO
    for archivo in Path(inbox).glob("*.json"):
        with archivo.open(encoding="utf-8") as f:
            for linea in f:
                mayor = max(mayor, json.loads(linea).get("id_multa") or 0)
    return mayor + 1


def emitir(inbox, inicio_id, lotes=12, por_lote=500, intervalo=2, semilla=42):
    if lotes < 1 or por_lote < 6 or intervalo < 0:
        raise ValueError("Se requiere al menos un lote de seis eventos.")
    rng = random.Random(semilla)
    eventos = []
    for i in range(lotes):
        if detener_productor.is_set():
            break
        instante = ahora()
        lote = [generar_evento(inicio_id + i * por_lote + j, rng, instante)
                for j in range(por_lote)]
        if i == 0:
            # Casos reproducibles: frontera estricta y calidad.
            for j, (velocidad, sector) in enumerate([
                (105, "Ruta Viva"), (110, "Simón Bolívar"),
                (135, "Simón Bolívar"), (280, "Mariscal Sucre"),
                (130, "Sector inválido"), (115, "Maldonado")
            ]):
                lote[j]["velocidad_kmh"] = velocidad
                lote[j]["sector_vial"] = sector
            lote[5]["fecha_hora"] = None
        archivo = escribir_lote(inbox, f"lote_{inicio_id+i*por_lote:016d}", lote)
        print(f"[PRODUCTOR] {archivo.name}: {len(lote)} eventos", flush=True)
        eventos.extend(lote)
        if i < lotes - 1:
            time.sleep(intervalo)
    return eventos
