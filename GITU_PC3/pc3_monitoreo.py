"""GITU - PC3: Monitoreo y Consulta"""
import zmq
import json
import sys
from datetime import datetime, timezone, timedelta


def timestamp_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def mostrar_menu():
    print("\n" + "=" * 65)
    print("  GITU - MONITOREO Y CONSULTA")
    print("=" * 65)
    print("  1. Consulta puntual (estado actual de una intersección)")
    print("  2. Consulta histórica (métricas en ventana de tiempo)")
    print("  3. Forzar VERDE (priorización - ej: paso de ambulancia)")
    print("  4. Forzar ROJO en una intersección")
    print("  5. Ver estado de todas las intersecciones")
    print("  6. Health Check del sistema (estado de la BD principal)")
    print("  0. Salir")
    print("  (La caída de PC3 se detecta automáticamente; para demostrarla,")
    print("   detenga el proceso pc3_persistencia.py)")
    print("=" * 65)


def consulta_puntual(socket):
    """Consulta el estado actual de una intersección."""
    inter = input("  Ingrese intersección (ej: INT_A1): ").strip().upper()
    if not inter:
        print("  ⚠️ Intersección no válida.")
        return

    solicitud = {
        "tipo": "CONSULTA_PUNTUAL",
        "interseccion": inter,
        "timestamp": timestamp_iso()
    }
    print(f"\n  📤 Enviando consulta puntual para {inter}...")
    socket.send_string(json.dumps(solicitud))
    respuesta = json.loads(socket.recv_string())

    if respuesta.get("status") == "OK":
        datos = respuesta.get("datos_actuales", {})
        estado = respuesta.get("estado_trafico", "?")
        print(f"\n  📊 ESTADO DE {inter}:")
        print(f"     Estado de tráfico: {estado}")
        print(f"     Longitud de cola (Q):    {datos.get('volumen_cola', '?')}")
        print(f"     Velocidad promedio (Vp): {datos.get('velocidad_promedio', '?')} km/h")
        print(f"     Vehículos contados (Cv): {datos.get('vehiculos_contados', '?')}")
        print(f"     Nivel congestión GPS:    {datos.get('nivel_congestion', '?')}")
        print(f"     Última lectura:          {datos.get('ultimo_timestamp', '?')}")
    else:
        print(f"  ⚠️ Error: {respuesta.get('mensaje', 'Desconocido')}")


def consulta_historica(socket):
    """Consulta histórica de métricas en una ventana temporal."""
    inter = input("  Ingrese intersección (ej: INT_A1): ").strip().upper()
    if not inter:
        print("  ⚠️ Intersección no válida.")
        return

    print("  Ventanas de tiempo disponibles:")
    print("    1. Última hora")
    print("    2. Últimas 2 horas")
    print("    3. Últimas 6 horas")
    print("    4. Personalizado")
    opcion = input("  Seleccione (1-4): ").strip()

    ahora = datetime.now(timezone.utc)
    if opcion == "1":
        desde = (ahora - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    elif opcion == "2":
        desde = (ahora - timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:%S")
    elif opcion == "3":
        desde = (ahora - timedelta(hours=6)).strftime("%Y-%m-%d %H:%M:%S")
    elif opcion == "4":
        desde = input("  Desde (YYYY-MM-DD HH:MM:SS): ").strip()
    else:
        desde = (ahora - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")

    hasta = ahora.strftime("%Y-%m-%d %H:%M:%S")

    solicitud = {
        "tipo": "CONSULTA_HISTORICA",
        "interseccion": inter,
        "desde": desde,
        "hasta": hasta,
        "timestamp": timestamp_iso()
    }
    print(f"\n  📤 Enviando consulta histórica para {inter} ({desde} → {hasta})...")
    socket.send_string(json.dumps(solicitud))
    respuesta = json.loads(socket.recv_string())

    if respuesta.get("status") == "OK":
        registros = respuesta.get("registros", [])
        total = respuesta.get("total", 0)
        print(f"\n  📈 HISTÓRICO DE {inter} ({total} registros):")
        print(f"  {'ID':>5} | {'Estado':20} | {'Cola':>5} | {'Vel':>5} | {'Veh':>5} | {'Acción':20}")
        print("  " + "-" * 75)
        for r in registros:
            print(f"  {r.get('id', '?'):>5} | {r.get('estado', '?'):20} | "
                  f"{r.get('volumen_cola', '?'):>5} | {r.get('velocidad_promedio', '?'):>5} | "
                  f"{r.get('vehiculos_contados', '?'):>5} | {r.get('accion_tomada', '-'):20}")
        if total == 0:
            print("  (Sin registros en este periodo)")
    else:
        print(f"  ⚠️ Error: {respuesta.get('mensaje', 'Desconocido')}")


def forzar_verde(socket):
    """Envía indicación directa para forzar verde (ola verde / ambulancia)."""
    inter = input("  Ingrese intersección (ej: INT_A1): ").strip().upper()
    if not inter:
        print("  ⚠️ Intersección no válida.")
        return

    duracion = input("  Duración en segundos (default: 60): ").strip()
    duracion = int(duracion) if duracion.isdigit() else 60

    motivo = input("  Motivo (ej: Paso de ambulancia): ").strip()

    solicitud = {
        "tipo": "FORZAR_VERDE",
        "interseccion": inter,
        "duracion_s": duracion,
        "motivo": motivo,
        "timestamp": timestamp_iso()
    }

    print(f"\n  🚑 Enviando indicación directa: FORZAR VERDE en {inter} por {duracion}s...")
    print(f"     Motivo: {motivo}")
    socket.send_string(json.dumps(solicitud))
    respuesta = json.loads(socket.recv_string())

    if respuesta.get("status") == "OK":
        print(f"  ✅ VERDE FORZADO en {inter}")
        resp_sem = respuesta.get("respuesta_semaforo", {})
        print(f"     Semáforo: {resp_sem.get('estado', '?')} ({resp_sem.get('modo', '?')})")
        print(f"     Duración: {respuesta.get('duracion_s')}s")
    else:
        print(f"  ⚠️ Error: {respuesta.get('mensaje', 'Desconocido')}")


def forzar_rojo(socket):
    """Envía indicación directa para forzar rojo."""
    inter = input("  Ingrese intersección (ej: INT_A1): ").strip().upper()
    if not inter:
        print("  ⚠️ Intersección no válida.")
        return

    solicitud = {
        "tipo": "FORZAR_ROJO",
        "interseccion": inter,
        "timestamp": timestamp_iso()
    }

    print(f"\n  🛑 Enviando indicación directa: FORZAR ROJO en {inter}...")
    socket.send_string(json.dumps(solicitud))
    respuesta = json.loads(socket.recv_string())

    if respuesta.get("status") == "OK":
        print(f"  ✅ ROJO FORZADO en {inter}")
    else:
        print(f"  ⚠️ Error: {respuesta.get('mensaje', 'Desconocido')}")


def consultar_todos_estados(socket):
    """Consulta el estado de todas las intersecciones."""
    solicitud = {
        "tipo": "CONSULTAR_ESTADOS",
        "timestamp": timestamp_iso()
    }
    print(f"\n  📤 Consultando estado de todas las intersecciones...")
    socket.send_string(json.dumps(solicitud))
    respuesta = json.loads(socket.recv_string())

    if respuesta.get("status") == "OK":
        estados = respuesta.get("estados", {})
        print(f"\n  📊 ESTADO GLOBAL DEL SISTEMA ({len(estados)} intersecciones):")
        print(f"  {'Intersección':15} | {'Estado':20} | {'Cola':>5} | {'Vel':>5} | {'Veh':>5} | {'GPS':>8}")
        print("  " + "-" * 80)
        for inter_id in sorted(estados.keys()):
            info = estados[inter_id]
            datos = info.get("datos", {})
            print(f"  {inter_id:15} | {info.get('estado', '?'):20} | "
                  f"{datos.get('volumen_cola', '?'):>5} | "
                  f"{datos.get('velocidad_promedio', '?'):>5} | "
                  f"{datos.get('vehiculos_contados', '?'):>5} | "
                  f"{datos.get('nivel_congestion', '?'):>8}")
    else:
        print(f"  ⚠️ Error: {respuesta.get('mensaje', 'Desconocido')}")


def health_check(socket):
    """Verifica la salud del sistema."""
    solicitud = {
        "tipo": "HEALTH_CHECK",
        "timestamp": timestamp_iso()
    }
    print("\n  🏥 Ejecutando Health Check...")
    socket.send_string(json.dumps(solicitud))
    respuesta = json.loads(socket.recv_string())

    if respuesta.get("status") == "OK":
        print(f"  ✅ Sistema operativo")
        print(f"     BD principal activa: {respuesta.get('bd_principal_activa', '?')}")
        print(f"     Eventos procesados:  {respuesta.get('eventos_procesados', '?')}")
        print(f"     Timestamp:           {respuesta.get('timestamp', '?')}")
    else:
        print(f"  ⚠️ Error: {respuesta.get('mensaje', 'Desconocido')}")


def iniciar_monitoreo():
    """Arranca el servicio de monitoreo con menú interactivo."""
    with open("init_city.json") as f:
        config = json.load(f)

    context = zmq.Context()
    socket_req = context.socket(zmq.REQ)
    ip_analitica = config["network"]["analytics_ip"]
    puerto = config["network"]["monitor_req_rep_port"]
    socket_req.connect(f"tcp://{ip_analitica}:{puerto}")

    # Timeout para evitar bloqueo si analítica no responde
    socket_req.setsockopt(zmq.RCVTIMEO, 10000)  # 10 segundos

    print("=" * 65)
    print("  GITU - PC3: SERVICIO DE MONITOREO Y CONSULTA")
    print("=" * 65)
    print(f"  Conectado a analítica: tcp://{ip_analitica}:{puerto}")
    print("=" * 65)

    while True:
        mostrar_menu()
        opcion = input("\n  Seleccione una opción: ").strip()

        try:
            if opcion == "1":
                consulta_puntual(socket_req)
            elif opcion == "2":
                consulta_historica(socket_req)
            elif opcion == "3":
                forzar_verde(socket_req)
            elif opcion == "4":
                forzar_rojo(socket_req)
            elif opcion == "5":
                consultar_todos_estados(socket_req)
            elif opcion == "6":
                health_check(socket_req)
            elif opcion == "0":
                print("\n  Cerrando monitoreo...")
                break
            else:
                print("  ⚠️ Opción no válida.")
        except zmq.error.Again:
            print("  ⚠️ TIMEOUT: No se recibió respuesta de la analítica.")
            print("     Posible fallo en PC2. Reintentando conexión...")
            # Recrear socket para recuperar de estado inválido
            socket_req.close()
            socket_req = context.socket(zmq.REQ)
            socket_req.connect(f"tcp://{ip_analitica}:{puerto}")
            socket_req.setsockopt(zmq.RCVTIMEO, 10000)
        except KeyboardInterrupt:
            print("\n  Cerrando monitoreo...")
            break
        except Exception as e:
            print(f"  ⚠️ Error inesperado: {e}")
            # Recrear socket
            socket_req.close()
            socket_req = context.socket(zmq.REQ)
            socket_req.connect(f"tcp://{ip_analitica}:{puerto}")
            socket_req.setsockopt(zmq.RCVTIMEO, 10000)


if __name__ == "__main__":
    iniciar_monitoreo()
