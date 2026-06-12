"""GITU - PC2: Receptor de Réplica BD"""
import zmq
import json
import sqlite3
import os


def asegurar_bd_replica():
    """Crea la BD réplica si no existe."""
    if not os.path.exists("replica.db"):
        conexion = sqlite3.connect("replica.db")
        cursor = conexion.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS eventos_sensores (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sensor_id TEXT NOT NULL,
                tipo_sensor TEXT NOT NULL,
                interseccion TEXT NOT NULL,
                datos TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                recibido_en TEXT DEFAULT (datetime('now'))
            )
        ''')
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS estados_trafico (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                interseccion TEXT NOT NULL,
                estado TEXT NOT NULL,
                volumen_cola INTEGER,
                velocidad_promedio REAL,
                vehiculos_contados INTEGER,
                nivel_congestion TEXT,
                accion_tomada TEXT,
                timestamp TEXT DEFAULT (datetime('now'))
            )
        ''')
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS acciones_semaforo (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                interseccion TEXT NOT NULL,
                accion TEXT NOT NULL,
                origen TEXT NOT NULL,
                resultado TEXT,
                timestamp_solicitud TEXT,
                timestamp_ejecucion TEXT DEFAULT (datetime('now'))
            )
        ''')
        conexion.commit()
        conexion.close()
        print("[RÉPLICA] Base de datos replica.db creada.")


def guardar_en_replica(datos):
    """Inserta un registro en la BD réplica según su tipo."""
    conexion = sqlite3.connect("replica.db")
    cursor = conexion.cursor()

    tipo = datos.get("tipo_registro", "evento_sensor")

    try:
        if tipo == "evento_sensor":
            cursor.execute(
                "INSERT INTO eventos_sensores (sensor_id, tipo_sensor, interseccion, datos, timestamp) "
                "VALUES (?, ?, ?, ?, ?)",
                (datos["sensor_id"], datos["tipo_sensor"], datos["interseccion"],
                 json.dumps(datos["datos"]), datos["timestamp"])
            )
        elif tipo == "estado_trafico":
            cursor.execute(
                "INSERT INTO estados_trafico (interseccion, estado, volumen_cola, velocidad_promedio, "
                "vehiculos_contados, nivel_congestion, accion_tomada) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (datos["interseccion"], datos["estado"], datos.get("volumen_cola"),
                 datos.get("velocidad_promedio"), datos.get("vehiculos_contados"),
                 datos.get("nivel_congestion"), datos.get("accion_tomada"))
            )
        elif tipo == "accion_semaforo":
            cursor.execute(
                "INSERT INTO acciones_semaforo (interseccion, accion, origen, resultado, timestamp_solicitud) "
                "VALUES (?, ?, ?, ?, ?)",
                (datos["interseccion"], datos["accion"], datos["origen"],
                 datos.get("resultado"), datos.get("timestamp_solicitud"))
            )

        conexion.commit()
    except Exception as e:
        print(f"  ⚠️ Error al guardar en réplica: {e}")
    finally:
        conexion.close()


def iniciar_replica():
    """Arranca el receptor PULL para la BD réplica."""
    with open("init_city.json") as f:
        config = json.load(f)

    asegurar_bd_replica()

    context = zmq.Context()
    socket_pull = context.socket(zmq.PULL)
    puerto = config["network"]["replica_push_pull_port"]
    socket_pull.bind(f"tcp://*:{puerto}")

    print("=" * 65)
    print("  GITU - PC2: RECEPTOR BD RÉPLICA")
    print("=" * 65)
    print(f"  Puerto PULL: {puerto}")
    print(f"  Base de datos: replica.db")
    print("=" * 65)
    print("\n  Esperando datos del servicio de analítica...\n")

    contador = 0
    while True:
        mensaje = socket_pull.recv_string()
        try:
            datos = json.loads(mensaje)
            guardar_en_replica(datos)
            contador += 1
            tipo = datos.get("tipo_registro", "?")
            inter = datos.get("interseccion", "?")
            print(f"  [{contador:05d}] RÉPLICA | {tipo:20s} | {inter} | Guardado ✓")
        except json.JSONDecodeError:
            print(f"  ⚠️ Mensaje inválido recibido")
        except Exception as e:
            print(f"  ⚠️ Error: {e}")


if __name__ == "__main__":
    iniciar_replica()
