"""GITU - Medición de desempeño para el informe de rendimiento.

Captura las dos variables dependientes de la Tabla 1 del enunciado:
  1) Cantidad de solicitudes almacenadas en la BD en un intervalo de 2 minutos.
  2) Tiempo desde que el usuario solicita una acción hasta que el semáforo cambia.

Sirve tanto para el diseño base como para el diseño con broker multihilo
(la diferencia está en cómo se arranca pc1_broker.py).

Cada ejecución escribe una fila en `resultados.csv` (en la misma carpeta) con
columnas: escenario,diseño,metrica,valor,unidad. Así se acumulan todas las
mediciones para luego graficarlas y llenar las tablas del informe.

Uso (desde la carpeta GITU/):
  python medir_desempeno.py bd --etiqueta E1-base [--segundos 120]
  python medir_desempeno.py latencia INT_A1 --etiqueta E1-base [--rep 10]
"""
import argparse
import csv
import os
import sqlite3
import time
import json
import zmq

TABLAS = ["eventos_sensores", "estados_trafico", "acciones_semaforo"]
CSV_PATH = "resultados.csv"
CSV_CABECERA = ["escenario", "diseño", "metrica", "valor", "unidad"]


def _parsear_etiqueta(etiqueta):
    """Convierte 'E1-base' en ('E1', 'base')."""
    if "-" in etiqueta:
        esc, dis = etiqueta.split("-", 1)
        return esc.strip(), dis.strip()
    return etiqueta, ""


def guardar_resultado(etiqueta, metrica, valor, unidad):
    """Añade una fila al CSV (creando cabecera si el archivo no existe)."""
    escenario, diseño = _parsear_etiqueta(etiqueta)
    existe = os.path.exists(CSV_PATH)
    with open(CSV_PATH, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not existe:
            w.writerow(CSV_CABECERA)
        w.writerow([escenario, diseño, metrica, f"{valor:.2f}", unidad])
    print(f"  >> Guardado en {CSV_PATH}: {escenario},{diseño},{metrica},{valor:.2f},{unidad}")


def contar_filas(db):
    """Cuenta el total de filas almacenadas en la base de datos."""
    con = sqlite3.connect(db)
    cur = con.cursor()
    total = 0
    for tabla in TABLAS:
        try:
            cur.execute(f"SELECT COUNT(*) FROM {tabla}")
            total += cur.fetchone()[0]
        except sqlite3.Error:
            pass
    con.close()
    return total


def medir_bd(etiqueta, ventana=120, db="replica.db"):
    """Mide cuántas solicitudes se almacenan en la BD durante 'ventana' segundos."""
    print(f"  Midiendo crecimiento de {db} durante {ventana} s [{etiqueta}]...")
    inicio = contar_filas(db)
    print(f"  t0:        {inicio} filas")
    time.sleep(ventana)
    fin = contar_filas(db)
    almacenadas = fin - inicio
    print(f"  t0+{ventana}s:  {fin} filas")
    print(f"  >> Solicitudes almacenadas en {ventana} s: {almacenadas}")
    guardar_resultado(etiqueta, "throughput_2min", almacenadas, "filas/2min")


def medir_latencia(etiqueta, interseccion, repeticiones=10):
    """Mide la latencia promedio de una indicación directa (FORZAR_VERDE).

    Tras un timeout o error, el socket REQ queda inutilizable, por lo que se
    reconstruye antes de la siguiente repetición.
    """
    with open("init_city.json") as f:
        cfg = json.load(f)

    ctx = zmq.Context()
    ip = cfg["network"]["analytics_ip"]
    puerto = cfg["network"]["monitor_req_rep_port"]

    def _nuevo_sock():
        s = ctx.socket(zmq.REQ)
        s.setsockopt(zmq.RCVTIMEO, 5000)
        s.setsockopt(zmq.SNDTIMEO, 5000)
        s.setsockopt(zmq.LINGER, 0)
        s.connect(f"tcp://{ip}:{puerto}")
        return s

    sock = _nuevo_sock()
    tiempos = []
    print(f"  Midiendo latencia solicitud -> cambio de semáforo en {interseccion} [{etiqueta}]...")
    for i in range(repeticiones):
        solicitud = {"tipo": "FORZAR_VERDE", "interseccion": interseccion, "duracion_s": 5}
        t0 = time.perf_counter()
        try:
            sock.send_string(json.dumps(solicitud))
            resp = json.loads(sock.recv_string())
            dt_ms = (time.perf_counter() - t0) * 1000
            tiempos.append(dt_ms)
            print(f"  [{i+1}] {dt_ms:7.1f} ms  (status {resp.get('status')})")
        except (zmq.error.Again, zmq.error.ZMQError) as e:
            print(f"  [{i+1}] error/timeout: {e}")
            sock.close()
            sock = _nuevo_sock()
        time.sleep(0.5)

    if tiempos:
        promedio = sum(tiempos) / len(tiempos)
        print(f"  >> Latencia promedio: {promedio:.1f} ms "
              f"(min {min(tiempos):.1f} / max {max(tiempos):.1f})")
        guardar_resultado(etiqueta, "latencia_ms", promedio, "ms")
    else:
        print("  ⚠️ No se obtuvieron mediciones. Verifica que pc2_analitica.py esté corriendo.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Medición de desempeño GITU")
    parser.add_argument("modo", choices=["bd", "latencia"],
                        help="bd: cuenta filas en N segundos; latencia: tiempo de FORZAR_VERDE")
    parser.add_argument("interseccion", nargs="?", default="INT_A1",
                        help="Intersección para latencia (def. INT_A1). Ignorado en modo bd.")
    parser.add_argument("--etiqueta", required=True,
                        help="Etiqueta de la corrida, formato 'E1-base' o 'E2-multihilo'")
    parser.add_argument("--segundos", type=int, default=120,
                        help="Ventana de medición en modo bd (def. 120)")
    parser.add_argument("--rep", type=int, default=10,
                        help="Repeticiones en modo latencia (def. 10)")
    args = parser.parse_args()

    if args.modo == "bd":
        medir_bd(args.etiqueta, ventana=args.segundos)
    else:
        medir_latencia(args.etiqueta, args.interseccion, repeticiones=args.rep)
