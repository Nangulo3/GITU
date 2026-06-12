"""GITU - Inicialización de BD"""
import sqlite3
import sys
import os


def inicializar_bd(nombre_archivo):
    """Crea las tablas necesarias en la base de datos."""
    conexion = sqlite3.connect(nombre_archivo)
    cursor = conexion.cursor()

    # Tabla de eventos de sensores (telemetría cruda)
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

    # Tabla de estados de tráfico (resultado del análisis)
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

    # Tabla de acciones sobre semáforos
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
    print(f"[BD] Base de datos '{nombre_archivo}' inicializada con éxito.")
    print(f"     Tablas creadas: eventos_sensores, estados_trafico, acciones_semaforo")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "replica":
        inicializar_bd("replica.db")
    else:
        inicializar_bd("trafico.db")
