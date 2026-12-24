"""Pruebas aisladas de clasificación y watermark, sin eventos oficiales."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import tempfile
import random
import json

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"streaming"))
from simulador_radares import generar_evento, escritura_atomica, serializar
from procesamiento_streaming import crear_spark, preparar, clasificar, construir_flujos, iniciar, drenar, detener, leer_parquet

def ejecutar():
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp); (root/"dataset").mkdir()
        for f in ("contrato_datos.json","schema_multas.json"):
            (root/"dataset"/f).write_bytes((ROOT/"dataset"/f).read_bytes())
        run="test-spark"; rutas,schema,c=preparar(root,root/"storage",run)
        rutas["inbox"].mkdir(parents=True)
        radar=c["catalogo_radares"][0]; rng=random.Random(42)
        base=datetime.now(timezone.utc)-timedelta(minutes=2)
        start=c["streaming"]["id_evento_min"]
        def evento(i,v,clase,fecha=base):
            return generar_evento(start+i,rng,radar,run,c,fecha,clase,v)
        casos=[(evento(0,0,"normal"),None),(evento(1,110,"normal"),None),
               (evento(2,110.01,"exceso"),None),(evento(3,250,"exceso"),None),
               (evento(4,250.01,"error_radar"),"error_radar"),
               (evento(5,-1,"normal"),"velocidad_invalida"),(evento(6,None,"normal"),"velocidad_invalida")]
        casos[-1][0]["velocidad_kmh"]=None
        for i,v in enumerate([float("nan"),float("inf"),float("-inf")],7):
            e=evento(i,30,"normal"); e["velocidad_kmh"]=v; casos.append((e,"velocidad_invalida"))
        e=evento(10,30,"normal"); e["sector_vial"]="Ruta Viva"; casos.append((e,"radar_sector_incompatible"))
        e=evento(11,30,"normal"); e["id_radar"]="R99"; casos.append((e,"radar_invalido"))
        e=evento(12,30,"normal"); e["tipo_infraccion"]="Exceso Velocidad"; casos.append((e,"tipo_incompatible"))
        e=evento(13,30,"normal"); e["valor_multa_usd"]=100.; casos.append((e,"valor_incompatible"))
        e=evento(14,135,"exceso"); e["estado_pago"]="Pagada"; casos.append((e,"estado_incompatible"))
        e=evento(15,135,"exceso"); e["fecha_hora"]=None; casos.append((e,"fecha_invalida"))
        spark=crear_spark(); spark.sparkContext.setLogLevel("WARN"); qs={}
        try:
            filas=[]
            for e,esperado in casos:
                row=dict(e); row["fecha_hora"]=datetime.fromisoformat(row["fecha_hora"]) if row["fecha_hora"] else None
                if row["velocidad_kmh"] is not None: row["velocidad_kmh"]=float(row["velocidad_kmh"])
                filas.append(row)
            df=spark.createDataFrame(filas,schema)
            obtenido={r.id_multa:r.motivo_cuarentena for r in clasificar(df,c,run).select("id_multa","motivo_cuarentena").collect()}
            assert all(obtenido[e["id_multa"]]==esperado for e,esperado in casos)
            print(f"PASS clasificación: {len(casos)}/{len(casos)} casos",flush=True)
            primer=evento(100,135,"exceso")
            pulso=evento(101,80,"normal",base+timedelta(seconds=40))
            tardio=evento(102,135,"exceso",base-timedelta(seconds=60))
            flujos=construir_flujos(spark,rutas,schema,c,run,36); qs=iniciar(flujos,rutas)
            for i,e in enumerate([primer,pulso,tardio]):
                escritura_atomica(rutas["inbox"]/f"control_{i}.json",serializar(e)); drenar(qs)
            ventanas=leer_parquet(spark,rutas,"ventanas",flujos["ventanas"].schema).collect()
            alertas={r.id_multa for r in leer_parquet(spark,rutas,"alertas",flujos["alertas"].schema).select("id_multa").collect()}
            tardios=sum(o.get("numRowsDroppedByWatermark",0) for p in qs["ventanas"].recentProgress for o in p.get("stateOperators",[]))
            assert sum(r.n_eventos for r in ventanas)==1 and tardios>=1
            assert alertas=={primer["id_multa"],tardio["id_multa"]}
            print(f"PASS watermark: {tardios} tardío(s) fuera de ventanas; alerta tardía conservada; 1 evento en ventanas cerradas",flush=True)
        finally:
            detener(qs); spark.stop()

if __name__=="__main__": ejecutar()
