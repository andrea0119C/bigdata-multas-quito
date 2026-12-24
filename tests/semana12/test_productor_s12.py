"""No requiere Spark. Ejecutar desde raíz: python tests/semana12/test_productor_s12.py."""
import json
from pathlib import Path
import sys
import tempfile
from collections import Counter

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"streaming"))
from simulador_radares import producir, ruta_historico
from contrato_streaming import cargar, motivo_python

def ejecutar():
    c,_=cargar(ROOT); n=c["streaming"]["eventos_por_radar_ciclo"]
    with tempfile.TemporaryDirectory() as tmp:
        storage=Path(tmp)
        producir(ROOT,storage,"test",1,0)
        archivos=list(storage.glob("historico_radares/*/*.json"))
        assert len(archivos)==12 and all(len(p.read_bytes().splitlines())==n for p in archivos)
        prefijos={p:p.read_bytes() for p in archivos}
        producir(ROOT,storage,"test",2,0)
        assert len(list(storage.glob("inbox/test/lote_*.json")))==24
        assert all(p.read_bytes().startswith(prefijos[p]) and len(p.read_bytes().splitlines())==2*n for p in archivos)
        todos=[json.loads(l) for p in archivos for l in p.read_bytes().splitlines()]
        assert len(todos)==12000 and len({e["id_multa"] for e in todos})==12000
        assert Counter(e["id_radar"] for e in todos)=={r["id_radar"]:1000 for r in c["catalogo_radares"]}
        errores=Counter(motivo_python(e,c,"test") for e in todos)
        assert set(errores)<={None,"error_radar"}
        anteriores={p:p.read_bytes() for p in archivos}
        producir(ROOT,storage,"test",2,0)
        assert all(p.read_bytes()==anteriores[p] for p in archivos), "Reiniciar no debe duplicar"
        # Simula caída tras publicar lote durable, con escritura de histórico truncada.
        objetivo=archivos[0]; completo=objetivo.read_bytes()
        with objetivo.open("r+b") as f: f.truncate(len(completo)-15)
        producir(ROOT,storage,"test",2,0)
        assert objetivo.read_bytes()==completo, "Recuperar solo el fragmento faltante"
        producir(ROOT,storage,"test-otro",1,0)
        assert len(list(storage.glob("historico_radares/*/*.json")))==12
        eventos=[json.loads(l) for p in archivos for l in p.read_bytes().splitlines()]
        assert len(eventos)==18000 and len({e["id_multa"] for e in eventos})==18000
        assert all(len(p.read_bytes().splitlines())==1500 for p in archivos)
        print("PASS: 12 históricos; 500→1000 por radar, prefijo intacto; 12.000 IDs únicos; reejecución idempotente; recuperación de cola; IDs globales entre runs.")
        print("Distribución de cuarentena (dos ciclos):",dict(errores))

if __name__=="__main__": ejecutar()
