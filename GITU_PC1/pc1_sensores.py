"""GITU - PC1: Sensores de Tráfico"""
import zmq
import json
import time
import random
import sys
from datetime import datetime, timezone
from seguridad import firmar


def generar_id_sensores(config):
    """Genera la lista de intersecciones y sus sensor_ids a partir de la cuadrícula."""
    rows = config["city_grid"]["row_labels"]
    cols = config["city_grid"]["col_labels"]
    intersecciones = []
    for r in rows:
        for c in cols:
            inter_id = f"INT_{r}{c}"
            intersecciones.append({
                "interseccion": inter_id,
                "sensor_camara": f"CAM-{r}{c}",
                "sensor_espira": f"ESP-{r}{c}",
                "sensor_gps": f"GPS-{r}{c}"
            })
    return intersecciones


def timestamp_iso():
    """Retorna un timestamp ISO 8601 con zona UTC."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generar_evento_camara(sensor_info, congestionado=False):
    """
    EVENTO_LONGITUD_COLA (Lq)
    Mide: volumen de vehículos en espera y velocidad promedio.
    """
    if congestionado:
        volumen = random.randint(8, 20)       # Cola larga
        velocidad = random.randint(3, 15)     # Velocidad baja
    else:
        volumen = random.randint(0, 4)        # Cola corta (< 5 = normal)
        velocidad = random.randint(36, 50)    # Velocidad alta (> 35 = normal)

    return {
        "sensor_id": sensor_info["sensor_camara"],
        "tipo_sensor": "camara",
        "interseccion": sensor_info["interseccion"],
        "volumen": volumen,
        "velocidad_promedio": velocidad,
        "timestamp": timestamp_iso()
    }


def generar_evento_espira(sensor_info, congestionado=False):
    """
    EVENTO_CONTEO_VEHICULAR (Cv)
    Mide: número de vehículos que pasan por la espira en un intervalo.
    """
    intervalo = 30  # segundos, coincide con cambios de semáforo
    ts_ahora = datetime.now(timezone.utc)

    if congestionado:
        vehiculos = random.randint(20, 40)    # Muchos vehículos (>= 20 = congestión)
    else:
        vehiculos = random.randint(3, 15)     # Pocos vehículos (< 20 = normal)

    ts_inicio = ts_ahora.strftime("%Y-%m-%dT%H:%M:%SZ")
    ts_fin_dt = ts_ahora
    ts_fin = ts_fin_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    return {
        "sensor_id": sensor_info["sensor_espira"],
        "tipo_sensor": "espira_inductiva",
        "interseccion": sensor_info["interseccion"],
        "vehiculos_contados": vehiculos,
        "intervalo_segundos": intervalo,
        "timestamp_inicio": ts_inicio,
        "timestamp_fin": ts_fin
    }


def generar_evento_gps(sensor_info, congestionado=False):
    """
    EVENTO_DENSIDAD_DE_TRAFICO (Dt)
    Mide: velocidad promedio y nivel de congestión.
    Regla del enunciado:
      ALTA: velocidad < 10 km/h
      NORMAL: velocidad entre 11 y 39 km/h
      BAJA: velocidad > 40 km/h
    """
    if congestionado:
        velocidad = random.randint(3, 9)      # ALTA congestión
    else:
        velocidad = random.randint(40, 50)    # BAJA congestión

    # Determinar nivel según la regla del enunciado
    if velocidad < 10:
        nivel = "ALTA"
    elif velocidad <= 39:
        nivel = "NORMAL"
    else:
        nivel = "BAJA"

    return {
        "sensor_id": sensor_info["sensor_gps"],
        "tipo_sensor": "gps",
        "interseccion": sensor_info["interseccion"],
        "nivel_congestion": nivel,
        "velocidad_promedio": velocidad,
        "timestamp": timestamp_iso()
    }


def iniciar_sensores(modo="normal", inter_objetivo=None, periodo_override=None, copias=1):
    """Arranca todos los sensores y publica eventos periódicamente.

    Parámetro ``copias`` (default 1) controla cuántas veces se publica cada
    evento por ciclo. Sirve para emular el escenario E2 del enunciado
    ("2 sensores de cada tipo cada 5 s") sin levantar instancias adicionales.
    """
    with open("init_city.json") as f:
        config = json.load(f)

    context = zmq.Context()
    socket_pub = context.socket(zmq.PUB)
    puerto = config["network"]["sensor_pub_port"]
    socket_pub.bind(f"tcp://*:{puerto}")

    intersecciones = generar_id_sensores(config)
    periodo = periodo_override if periodo_override else config["sensors"]["camera_period_s"]

    print("=" * 65)
    print("  GITU - PC1: SENSORES DE TRÁFICO")
    print("=" * 65)
    print(f"  Modo:          {modo.upper()}")
    print(f"  Intersecciones: {[i['interseccion'] for i in intersecciones]}")
    print(f"  Periodo:       {periodo}s entre generación de eventos")
    print(f"  Copias/evento: {copias} (escenario {'E1' if copias == 1 else 'E2'})")
    print(f"  Puerto PUB:    {puerto}")
    if inter_objetivo:
        print(f"  >>> Objetivo de congestión: {inter_objetivo}")
    print("=" * 65 + "\n")

    # Espera para que el broker se suscriba (slow joiner problem de ZMQ)
    time.sleep(1)

    ciclo = 0
    while True:
        ciclo += 1
        print(f"\n--- Ciclo #{ciclo} [{timestamp_iso()}] ---")

        for sensor_info in intersecciones:
            inter_id = sensor_info["interseccion"]
            es_congestionado = (modo == "congestion" and inter_id == inter_objetivo)

            # Generar 3 eventos por intersección (uno por tipo de sensor)
            eventos = [
                generar_evento_camara(sensor_info, es_congestionado),
                generar_evento_espira(sensor_info, es_congestionado),
                generar_evento_gps(sensor_info, es_congestionado),
            ]

            for evento in eventos:
                # Integridad: firmar el evento con hash SHA-256 antes de publicar
                evento["hash"] = firmar(evento)
                topic = f"SENSOR_{evento['tipo_sensor'].upper()}"
                payload = json.dumps(evento)
                # Publicar `copias` veces por ciclo (escenario E2 usa copias=2)
                for _ in range(copias):
                    socket_pub.send_string(f"{topic} {payload}")

                # Imprimir resumen
                if evento["tipo_sensor"] == "camara":
                    detalle = f"Cola={evento['volumen']}, Vel={evento['velocidad_promedio']}"
                elif evento["tipo_sensor"] == "espira_inductiva":
                    detalle = f"Veh={evento['vehiculos_contados']}, Int={evento['intervalo_segundos']}s"
                else:
                    detalle = f"Nivel={evento['nivel_congestion']}, Vel={evento['velocidad_promedio']}"

                estado = "🔴 CONGEST" if es_congestionado else "🟢 Normal "
                print(f"  [{estado}] {evento['sensor_id']:8s} | {inter_id} | {detalle}")

        time.sleep(periodo)


if __name__ == "__main__":
    modo = sys.argv[1] if len(sys.argv) > 1 else "normal"
    objetivo = sys.argv[2] if len(sys.argv) > 2 else None
    periodo = int(sys.argv[3]) if len(sys.argv) > 3 else None
    copias = int(sys.argv[4]) if len(sys.argv) > 4 else 1
    iniciar_sensores(modo, objetivo, periodo, copias)
