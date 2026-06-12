"""GITU - PC3: Persistencia Principal"""
import zmq
import json
import sqlite3
import os
import threading


def responder_health(context, puerto):
    """Hilo que responde PONG a los latidos PING del health check de PC2.

    Mientras este proceso (PC3) esté vivo, contesta los latidos. Si PC3 cae,
    el socket deja de responder y PC2 detecta la caída automáticamente.
    """
    socket_rep = context.socket(zmq.REP)
    socket_rep.bind(f"tcp://*:{puerto}")
    print(f"  [HEALTH] Respondiendo latidos en el puerto {puerto}")
    while True:
        socket_rep.recv_string()
        socket_rep.send_string("PONG")


def asegurar_bd_principal():
    """Crea la BD principal si no existe."""
    if not os.path.exists("trafico.db"):
        conexion = sqlite3.connect("trafico.db")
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
        print("[BD PRINCIPAL] Base de datos trafico.db creada.")
    else:
        # Asegurar tablas existen
        conexion = sqlite3.connect("trafico.db")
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


def guardar_en_bd(datos):
    """Inserta un registro en la BD principal según su tipo."""
    conexion = sqlite3.connect("trafico.db")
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
        print(f"  ⚠️ Error al guardar en BD principal: {e}")
    finally:
        conexion.close()


def iniciar_persistencia():
    """Arranca el receptor PULL para la BD principal."""
    with open("init_city.json") as f:
        config = json.load(f)

    asegurar_bd_principal()

    context = zmq.Context()
    socket_pull = context.socket(zmq.PULL)
    puerto = config["network"]["persist_push_pull_port"]
    socket_pull.bind(f"tcp://*:{puerto}")

    # Hilo de health check: responde los latidos de PC2
    puerto_health = config["network"]["health_port"]
    t_health = threading.Thread(target=responder_health, args=(context, puerto_health), daemon=True)
    t_health.start()

    print("=" * 65)
    print("  GITU - PC3: SERVICIO DE PERSISTENCIA (BD PRINCIPAL)")
    print("=" * 65)
    print(f"  Puerto PULL: {puerto}")
    print(f"  Puerto HEALTH: {puerto_health}")
    print(f"  Base de datos: trafico.db")
    print("=" * 65)
    print("\n  Esperando datos del servicio de analítica...\n")

    contador = 0
    while True:
        mensaje = socket_pull.recv_string()
        try:
            datos = json.loads(mensaje)
            guardar_en_bd(datos)
            contador += 1
            tipo = datos.get("tipo_registro", "?")
            inter = datos.get("interseccion", "?")
            print(f"  [{contador:05d}] BD PRINCIPAL | {tipo:20s} | {inter} | Guardado ✓")
        except json.JSONDecodeError:
            print(f"  ⚠️ Mensaje inválido recibido")
        except Exception as e:
            print(f"  ⚠️ Error: {e}")


if __name__ == "__main__":
    iniciar_persistencia()
