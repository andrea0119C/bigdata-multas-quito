"""Productor independiente. Inbox inmutable + 12 JSON Lines acumulativos."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import random
import time

from contrato_streaming import cargar, validar_run_id

def ahora():
    return datetime.now(timezone.utc)

def serializar(e):
    return (json.dumps(e, ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n").encode("utf-8")

def sincronizar_dir(path):
    if os.name != "nt":
        fd = os.open(path, os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)

def escritura_atomica(path, contenido, reemplazar=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + path.name + ".tmp")
    if path.exists() and not reemplazar:
        raise FileExistsError(path)
    with tmp.open("wb") as f:
        f.write(contenido); f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)
    sincronizar_dir(path.parent)

def escribir_estado(path, datos):
    escritura_atomica(path, json.dumps(datos, ensure_ascii=False, indent=2).encode("utf-8"), True)

@contextmanager
def bloqueo_productor(storage):
    """Un solo productor por volumen; el SO libera el bloqueo al terminar."""
    path = storage / "state/productor.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a+b") as f:
        f.seek(0)
        if os.name == "nt":
            import msvcrt
            if not f.read(1): f.write(b"0"); f.flush()
            f.seek(0); msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try: yield
        finally:
            if os.name == "nt":
                f.seek(0); msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(f, fcntl.LOCK_UN)

def generar_evento(id_multa, rng, radar, run_id, c, fecha=None, clase=None, velocidad=None):
    s = c["streaming"]; h = c["hash"]; m = c["monto"]
    if clase is None:
        clases = list(s["probabilidades"])
        clase = rng.choices(clases, weights=[s["probabilidades"][k] for k in clases], k=1)[0]
    if velocidad is None:
        lo, hi = s["rangos_velocidad_kmh"][clase]
        velocidad = rng.randint(round(lo*100), round(hi*100))/100
    regla = s["clasificacion"]["invalido" if clase == "error_radar" else clase]
    vehiculo = rng.randint(h["id_vehiculo_min"], h["id_vehiculo_max"])
    monto = rng.randint(round(m["min_usd"]*100), round(m["max_usd"]*100))/100 if clase == "exceso" else None
    return {"id_multa": id_multa,
            "placa_hash": hashlib.sha256(f"{h['prefijo']}{vehiculo}".encode(h["codificacion"])).hexdigest()[:h["longitud"]],
            "fecha_hora": (fecha or ahora()).isoformat(timespec="milliseconds"),
            "sector_vial": radar["sector_vial"],
            "tipo_infraccion": regla["tipo_infraccion"],
            "velocidad_kmh": velocidad, "valor_multa_usd": monto,
            "estado_pago": regla["estado_pago"], "id_radar": radar["id_radar"], "run_id": run_id}

def ruta_historico(storage, radar):
    return storage / "historico_radares" / radar["sector_slug"] / (radar["radar_slug"] + ".json")

def lotes_publicados(storage):
    # Nombre incluye el ID inicial, global, para recuperar el orden de publicación.
    return sorted(storage.glob("inbox/*/lote_*.json"), key=lambda p: int(p.stem.rsplit("_",1)[1]))

def leer_lote(path):
    return [json.loads(l) for l in path.read_bytes().splitlines()]

def reconciliar_historicos(storage, c):
    """Inbox es el registro durable de lotes. Añade solo sufijo faltante tras una caída."""
    archivos = lotes_publicados(storage)
    por_radar = {r["id_radar"]: [] for r in c["catalogo_radares"]}
    max_id = c["streaming"]["id_evento_min"] - 1
    ultimo = max_id
    n = c["streaming"]["eventos_por_radar_ciclo"]
    for path in archivos:
        eventos = leer_lote(path)
        if len(eventos) != n: raise ValueError(f"Lote incompleto: {path}")
        ids = [e["id_multa"] for e in eventos]
        if ids != list(range(ids[0], ids[0]+n)) or ids[0] <= ultimo:
            raise ValueError(f"IDs no consecutivos dentro del lote o repetidos: {path}")
        if ids[0] != int(path.stem.rsplit("_",1)[1]): raise ValueError("Nombre/ID no coincide")
        rid = eventos[0]["id_radar"]
        if not all(e["id_radar"] == rid and e["run_id"] == path.parent.name for e in eventos):
            raise ValueError(f"Lote heterogéneo: {path}")
        radar = next((r for r in c["catalogo_radares"] if r["id_radar"] == rid),None)
        if not radar or any(e["sector_vial"] != radar["sector_vial"] for e in eventos):
            raise ValueError(f"Radar/sector incorrecto: {path}")
        por_radar[rid].append(path)
        ultimo = ids[-1]; max_id = max(max_id, ultimo)
    for radar in c["catalogo_radares"]:
        destino = ruta_historico(storage,radar)
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.touch(exist_ok=True)
        # Verifica línea a línea el prefijo ya persistido; no reescribe eventos completos.
        with destino.open("r+b") as f:
            for lote in por_radar[radar["id_radar"]]:
                with lote.open("rb") as src:
                    for esperado in src:
                        pos = f.tell(); actual = f.readline()
                        if actual == esperado: continue
                        if esperado.startswith(actual) and not f.read(1):
                            f.seek(pos+len(actual)); f.write(esperado[len(actual):]); f.flush()
                        else: raise ValueError(f"Histórico divergente: {destino}, byte {pos}")
            if f.read(1): raise ValueError(f"Histórico tiene eventos sin lote durable: {destino}")
            f.flush(); os.fsync(f.fileno())
    return max_id

def reservar(storage, minimo, n):
    path = storage / "state/next_id.json"
    actual = json.loads(path.read_text())["next_id"] if path.exists() else minimo
    inicio = max(actual, minimo)
    escribir_estado(path, {"next_id":inicio+n})  # Se reserva antes de publicar; una caída puede dejar huecos, nunca reutiliza.
    return inicio

def producir(root, storage, run_id, ciclos, intervalo=None, estado="demo"):
    c,_ = cargar(root); validar_run_id(run_id); storage=Path(storage).resolve()
    s=c["streaming"]; n=s["eventos_por_radar_ciclo"]
    if ciclos < 1 or (estado=="oficial" and ciclos < s["ciclos_oficiales"]):
        raise ValueError("Oficial requiere al menos los ciclos del contrato")
    intervalo=s["intervalo_segundos"] if intervalo is None else intervalo
    if intervalo < 0: raise ValueError("intervalo negativo")
    if estado=="oficial" and intervalo != s["intervalo_segundos"]:
        raise ValueError("Oficial requiere intervalo del contrato")
    inbox=storage/"inbox"/run_id; inbox.mkdir(parents=True, exist_ok=True)
    manifest=storage/"state"/"runs"/(run_id+".json")
    with bloqueo_productor(storage):
        anterior=json.loads(manifest.read_text()) if manifest.exists() else {}
        if anterior and anterior["estado_ejecucion"] != estado: raise ValueError("No mezclar demo y oficial")
        max_id=reconciliar_historicos(storage,c)
        existentes={}
        for p in inbox.glob("lote_*.json"):
            _, ciclo, rid, _ = p.stem.split("_")
            key=(int(ciclo),rid)
            if key in existentes: raise ValueError(f"Lote repetido {key}")
            existentes[key]=p
        if any(k[0] > ciclos for k in existentes):
            raise ValueError("El objetivo de ciclos no puede ser menor que los ya publicados")
        def publicar_manifest(status):
            escribir_estado(manifest, {"run_id":run_id,"estado_ejecucion":estado,"estado":status,
                "version_contrato":c["version_contrato"], "ciclos_objetivo":ciclos,
                "archivos_publicados":len(existentes),"eventos_publicados":len(existentes)*n,
                "eventos_por_radar_ciclo":n, "fecha_utc":ahora().isoformat()})
        publicar_manifest("en_proceso")
        for ciclo in range(1,ciclos+1):
            faltantes=[r for r in c["catalogo_radares"] if (ciclo,r["id_radar"]) not in existentes]
            if not faltantes: continue
            inicio_ciclo=time.monotonic(); fecha=ahora()
            for radar in faltantes:
                rid=radar["id_radar"]
                semilla=int(hashlib.sha256(f"{run_id}:{ciclo}:{rid}".encode()).hexdigest()[:16],16)
                rng=random.Random(semilla)
                inicio=reservar(storage,max_id+1,n)
                eventos=[generar_evento(inicio+i,rng,radar,run_id,c,fecha) for i in range(n)]
                contenido=b"".join(serializar(e) for e in eventos)
                destino=inbox/f"lote_{ciclo:06d}_{rid}_{inicio:016d}.json"
                escritura_atomica(destino,contenido)
                with ruta_historico(storage,radar).open("ab") as f:
                    f.write(contenido); f.flush(); os.fsync(f.fileno())
                existentes[(ciclo,rid)]=destino
                max_id=inicio+n-1
            publicar_manifest("en_proceso")
            print(f"Ciclo {ciclo}: {len(faltantes)} lotes nuevos; {len(existentes)*n} eventos del run",flush=True)
            if ciclo<ciclos: time.sleep(max(0,intervalo-(time.monotonic()-inicio_ciclo)))
        publicar_manifest("completo")
        print(f"Run {run_id}: {len(existentes)} lotes, {len(existentes)*n} eventos",flush=True)
        return json.loads(manifest.read_text())

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",default=str(Path(__file__).resolve().parents[1]))
    p.add_argument("--storage",required=True); p.add_argument("--run",required=True)
    p.add_argument("--ciclos",type=int,default=12,help="Total objetivo del mismo run; aumentar para añadir ciclos")
    p.add_argument("--intervalo",type=float); p.add_argument("--estado",choices=["demo","oficial"],default="demo")
    a=p.parse_args(); producir(a.root,a.storage,a.run,a.ciclos,a.intervalo,a.estado)
