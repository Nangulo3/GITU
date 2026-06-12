"""GITU - PC2: Servicio de Analítica"""
import zmq
import json
import time
import threading
import sqlite3
from datetime import datetime, timezone
from collections import defaultdict
from seguridad import verificar


def timestamp_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class MotorReglas:
    """
    Motor de reglas analíticas para evaluar condiciones de tráfico.

    - TRAFICO_NORMAL
    - CONGESTION
    - PRIORIDAD_ACTIVA
    """

    def __init__(self, config):
        self.reglas = config["reglas"]
        # Últimos valores conocidos por intersección
        self.ultimos_datos = defaultdict(lambda: {
            "volumen_cola": 0,
            "velocidad_promedio": 50,
            "vehiculos_contados": 0,
            "nivel_congestion": "BAJA",
            "ultimo_timestamp": None
        })
        # Última vez (epoch) que se recibió un evento de cada sensor por intersección
        # Estructura: {interseccion: {tipo_sensor: t_unix}}
        self.ultima_actividad = defaultdict(dict)
        # Estado actual por intersección
        self.estados = {}
        # Prioridades activas (por indicación directa)
        self.prioridades = {}
        self.lock = threading.Lock()

    def actualizar_datos(self, evento):
        """Actualiza los datos más recientes de una intersección según el tipo de sensor."""
        inter = evento.get("interseccion", "DESCONOCIDA")
        tipo = evento.get("tipo_sensor", "")

        with self.lock:
            datos = self.ultimos_datos[inter]

            if tipo == "camara":
                datos["volumen_cola"] = evento.get("volumen", 0)
                datos["velocidad_promedio"] = evento.get("velocidad_promedio", 50)
                datos["ultimo_timestamp"] = evento.get("timestamp")
            elif tipo == "espira_inductiva":
                datos["vehiculos_contados"] = evento.get("vehiculos_contados", 0)
                datos["ultimo_timestamp"] = evento.get("timestamp_fin")
            elif tipo == "gps":
                datos["nivel_congestion"] = evento.get("nivel_congestion", "BAJA")
                datos["velocidad_promedio"] = evento.get("velocidad_promedio", 50)
                datos["ultimo_timestamp"] = evento.get("timestamp")

            # Registrar actividad del sensor (epoch) para la vigilancia
            if tipo:
                self.ultima_actividad[inter][tipo] = time.time()

    def evaluar(self, interseccion):
        """
        Evalúa las reglas de tráfico para una intersección.
        Retorna: (estado, accion_recomendada)
        """
        with self.lock:
            # Verificar si hay prioridad activa
            if interseccion in self.prioridades:
                return "PRIORIDAD_ACTIVA", "FORZAR_VERDE"

            datos = self.ultimos_datos[interseccion]
            q = datos["volumen_cola"]          # Longitud de cola (cámara)
            vp = datos["velocidad_promedio"]    # Velocidad promedio (cámara/GPS)
            cv = datos["vehiculos_contados"]   # Conteo vehicular (espira)
            nivel = datos["nivel_congestion"]  # Nivel de densidad (GPS)

            umbral_q = self.reglas["congestion"]["queue_threshold"]
            umbral_vp = self.reglas["congestion"]["speed_threshold"]
            umbral_cv = self.reglas["congestion"]["count_threshold"]

            # Regla de CONGESTIÓN: correlación de los 3 sensores.
            # Se declara congestión si al menos 2 de las 3 condiciones se cumplen.
            cond_cola = q >= umbral_q                       # cámara
            cond_velocidad = (vp <= umbral_vp) or (nivel == "ALTA")  # cámara/GPS
            cond_conteo = cv >= umbral_cv                   # espira
            if sum([cond_cola, cond_velocidad, cond_conteo]) >= 2:
                self.estados[interseccion] = "CONGESTION"
                return "CONGESTION", "EXTENDER_VERDE"

            # Regla de TRÁFICO NORMAL: Q < 5 AND Vp > 35 AND Cv < 20
            self.estados[interseccion] = "TRAFICO_NORMAL"
            return "TRAFICO_NORMAL", "MODO_NORMAL"

    def activar_prioridad(self, interseccion, duracion_s=60):
        """Activa prioridad (ola verde) en una intersección por indicación directa."""
        with self.lock:
            self.prioridades[interseccion] = {
                "inicio": time.time(),
                "duracion_s": duracion_s
            }
            self.estados[interseccion] = "PRIORIDAD_ACTIVA"

    def desactivar_prioridad(self, interseccion):
        """Desactiva prioridad en una intersección."""
        with self.lock:
            if interseccion in self.prioridades:
                del self.prioridades[interseccion]

    def limpiar_prioridades_expiradas(self):
        """Remueve prioridades cuya duración ha expirado."""
        with self.lock:
            ahora = time.time()
            expiradas = []
            for inter, prio in self.prioridades.items():
                if ahora - prio["inicio"] > prio["duracion_s"]:
                    expiradas.append(inter)
            for inter in expiradas:
                del self.prioridades[inter]
                self.estados[inter] = "TRAFICO_NORMAL"
                print(f"  ⏰ Prioridad expirada en {inter}, volviendo a NORMAL")
            return expiradas


class ServicioAnalitica:
    """Servicio principal de analítica que coordina todo el flujo."""

    def __init__(self):
        with open("init_city.json") as f:
            self.config = json.load(f)

        self.motor = MotorReglas(self.config)
        self.context = zmq.Context()
        self.bd_principal_activa = True
        self.contador_eventos = 0
        self.lock_contador = threading.Lock()

        # Vigilancia de sensores (modelo de fallos: nodo sensor caído)
        self.sensores_offline = set()
        self.umbral_sensor_offline = 30  # segundos sin eventos para marcar OFFLINE

        # Sincronización de la BD principal al recuperar PC3
        self.lock_failover = threading.Lock()
        self.t_outage_start = None  # 'YYYY-MM-DD HH:MM:SS' UTC

        # --- Sockets ZMQ ---
        # SUB: recibe de broker (PC1)
        self.socket_sub = self.context.socket(zmq.SUB)
        ip_broker = self.config["network"]["broker_ip"]
        puerto_broker = self.config["network"]["broker_pub_port"]
        self.socket_sub.connect(f"tcp://{ip_broker}:{puerto_broker}")
        for topico in ["SENSOR_CAMARA", "SENSOR_ESPIRA_INDUCTIVA", "SENSOR_GPS"]:
            self.socket_sub.setsockopt_string(zmq.SUBSCRIBE, topico)

        # REQ: envía a semáforos (PC2 local)
        self.socket_req_sem = self.context.socket(zmq.REQ)
        puerto_sem = self.config["network"]["control_req_rep_port"]
        self.socket_req_sem.connect(f"tcp://127.0.0.1:{puerto_sem}")

        # PUSH: envía a persistencia principal (PC3)
        self.socket_push_principal = self.context.socket(zmq.PUSH)
        ip_persistencia = self.config["network"]["monitor_ip"]
        puerto_persist = self.config["network"]["persist_push_pull_port"]
        self.socket_push_principal.connect(f"tcp://{ip_persistencia}:{puerto_persist}")

        # PUSH: envía a réplica (PC2 local)
        self.socket_push_replica = self.context.socket(zmq.PUSH)
        puerto_replica = self.config["network"]["replica_push_pull_port"]
        self.socket_push_replica.connect(f"tcp://127.0.0.1:{puerto_replica}")

        # REP: recibe indicaciones del monitoreo (PC3)
        self.socket_rep_monitor = self.context.socket(zmq.REP)
        puerto_monitor = self.config["network"]["monitor_req_rep_port"]
        self.socket_rep_monitor.bind(f"tcp://*:{puerto_monitor}")

    def enviar_a_persistencia(self, registro):
        """Envía un registro a la BD principal y a la réplica.

        El lock de failover serializa los envíos para evitar carreras con la
        sincronización de catch-up del hilo de health check.
        """
        payload = json.dumps(registro)
        try:
            with self.lock_failover:
                # Siempre enviar a réplica
                self.socket_push_replica.send_string(payload)
                # Enviar a principal solo si está activa
                if self.bd_principal_activa:
                    self.socket_push_principal.send_string(payload)
        except Exception as e:
            print(f"  ⚠️ Error enviando a persistencia: {e}")

    def catch_up_principal(self, t_inicio):
        """Sincroniza la BD principal copiando desde la réplica todos los
        registros insertados a partir de t_inicio. Se invoca al recuperarse PC3.
        """
        if not t_inicio:
            return
        try:
            con = sqlite3.connect("replica.db")
            cur = con.cursor()
            enviados = 0

            cur.execute(
                "SELECT sensor_id, tipo_sensor, interseccion, datos, timestamp "
                "FROM eventos_sensores WHERE recibido_en >= ? ORDER BY id",
                (t_inicio,))
            for sensor_id, tipo_sensor, inter, datos_json, ts in cur.fetchall():
                reg = {
                    "tipo_registro": "evento_sensor",
                    "sensor_id": sensor_id, "tipo_sensor": tipo_sensor,
                    "interseccion": inter, "datos": json.loads(datos_json),
                    "timestamp": ts,
                }
                self.socket_push_principal.send_string(json.dumps(reg))
                enviados += 1

            cur.execute(
                "SELECT interseccion, estado, volumen_cola, velocidad_promedio, "
                "vehiculos_contados, nivel_congestion, accion_tomada "
                "FROM estados_trafico WHERE timestamp >= ? ORDER BY id",
                (t_inicio,))
            for inter, estado, vc, vp, vh, nc, acc in cur.fetchall():
                reg = {
                    "tipo_registro": "estado_trafico", "interseccion": inter,
                    "estado": estado, "volumen_cola": vc,
                    "velocidad_promedio": vp, "vehiculos_contados": vh,
                    "nivel_congestion": nc, "accion_tomada": acc,
                }
                self.socket_push_principal.send_string(json.dumps(reg))
                enviados += 1

            cur.execute(
                "SELECT interseccion, accion, origen, resultado, timestamp_solicitud "
                "FROM acciones_semaforo WHERE timestamp_ejecucion >= ? ORDER BY id",
                (t_inicio,))
            for inter, accion, origen, resultado, ts_sol in cur.fetchall():
                reg = {
                    "tipo_registro": "accion_semaforo", "interseccion": inter,
                    "accion": accion, "origen": origen,
                    "resultado": resultado, "timestamp_solicitud": ts_sol,
                }
                self.socket_push_principal.send_string(json.dumps(reg))
                enviados += 1

            con.close()
            print(f"  🔁 Catch-up completado: {enviados} registros copiados de "
                  f"réplica a principal desde {t_inicio}")
        except Exception as e:
            print(f"  ⚠️ Error en catch-up: {e}")

    def enviar_comando_semaforo(self, interseccion, accion, origen="ANALITICA"):
        """Envía un comando al servicio de control de semáforos y espera ACK."""
        comando = {
            "interseccion": interseccion,
            "accion": accion,
            "timestamp": timestamp_iso()
        }
        try:
            self.socket_req_sem.send_string(json.dumps(comando))
            respuesta_raw = self.socket_req_sem.recv_string()
            respuesta = json.loads(respuesta_raw)

            # Registrar acción en persistencia
            registro_accion = {
                "tipo_registro": "accion_semaforo",
                "interseccion": interseccion,
                "accion": accion,
                "origen": origen,
                "resultado": respuesta.get("status", "?"),
                "timestamp_solicitud": comando["timestamp"]
            }
            self.enviar_a_persistencia(registro_accion)

            return respuesta
        except Exception as e:
            print(f"  ⚠️ Error comunicando con semáforo: {e}")
            return {"status": "ERROR", "mensaje": str(e)}

    def procesar_evento(self, evento):
        """Procesa un evento de sensor: actualiza datos, evalúa reglas, actúa."""
        inter = evento.get("interseccion", "?")
        tipo = evento.get("tipo_sensor", "?")

        with self.lock_contador:
            self.contador_eventos += 1
            num = self.contador_eventos

        # 1. Actualizar datos del motor de reglas
        self.motor.actualizar_datos(evento)

        # 2. Registrar evento en persistencia
        registro = {
            "tipo_registro": "evento_sensor",
            "sensor_id": evento.get("sensor_id", "?"),
            "tipo_sensor": tipo,
            "interseccion": inter,
            "datos": evento,
            "timestamp": evento.get("timestamp", evento.get("timestamp_fin", timestamp_iso()))
        }
        self.enviar_a_persistencia(registro)

        # 3. Evaluar reglas
        estado, accion = self.motor.evaluar(inter)

        # 4. Imprimir resultado del análisis
        if estado == "CONGESTION":
            datos = self.motor.ultimos_datos[inter]
            print(f"  🔴 [{num:05d}] {inter} | CONGESTIÓN DETECTADA")
            print(f"         Cola={datos['volumen_cola']}, Vel={datos['velocidad_promedio']}, "
                  f"Veh={datos['vehiculos_contados']}")
            print(f"         -> Acción: {accion}")

            # Enviar comando al semáforo
            resp = self.enviar_comando_semaforo(inter, accion)
            print(f"         <- Semáforo responde: {resp.get('status')}")

            # Registrar estado en persistencia
            reg_estado = {
                "tipo_registro": "estado_trafico",
                "interseccion": inter,
                "estado": estado,
                "volumen_cola": datos["volumen_cola"],
                "velocidad_promedio": datos["velocidad_promedio"],
                "vehiculos_contados": datos["vehiculos_contados"],
                "nivel_congestion": datos["nivel_congestion"],
                "accion_tomada": accion
            }
            self.enviar_a_persistencia(reg_estado)

        elif estado == "PRIORIDAD_ACTIVA":
            print(f"  🚑 [{num:05d}] {inter} | PRIORIDAD ACTIVA (Ola Verde)")
            resp = self.enviar_comando_semaforo(inter, "FORZAR_VERDE", "OPERADOR")
            print(f"         <- Semáforo responde: {resp.get('status')}")

        else:
            # Tráfico normal - imprimir de forma condensada
            if tipo == "camara":
                detalle = f"Cola={evento.get('volumen', 0)}, Vel={evento.get('velocidad_promedio', 0)}"
            elif tipo == "espira_inductiva":
                detalle = f"Veh={evento.get('vehiculos_contados', 0)}"
            else:
                detalle = f"Nivel={evento.get('nivel_congestion', '?')}, Vel={evento.get('velocidad_promedio', 0)}"
            print(f"  🟢 [{num:05d}] {inter} | {tipo:18s} | {detalle} | NORMAL")

    def hilo_telemetria(self):
        """Hilo que recibe y procesa la telemetría de sensores."""
        print("  [HILO TELEMETRÍA] Escuchando eventos del broker...\n")
        while True:
            try:
                mensaje = self.socket_sub.recv_string()
                _, datos_json = mensaje.split(" ", 1)
                evento = json.loads(datos_json)
                # Integridad: descartar eventos cuyo hash SHA-256 no coincide
                if not verificar(evento):
                    print(f"  ⚠️ Evento descartado por integridad (hash inválido): "
                          f"{evento.get('sensor_id', '?')}")
                    continue
                self.procesar_evento(evento)
            except Exception as e:
                print(f"  ⚠️ Error procesando telemetría: {e}")

    def hilo_monitoreo(self):
        """
        Hilo que atiende solicitudes del servicio de monitoreo (PC3).
        Tipos de solicitud:
          - CONSULTA_HISTORICA: métricas agregadas en ventana temporal
          - CONSULTA_PUNTUAL: estado actual de una intersección
          - FORZAR_VERDE: indicación directa (ambulancia)
          - FORZAR_ROJO: indicación directa
          - CONSULTAR_ESTADOS: estado de todos los semáforos
        """
        print("  [HILO MONITOREO] Escuchando solicitudes del monitoreo...\n")
        while True:
            try:
                mensaje = self.socket_rep_monitor.recv_string()
                solicitud = json.loads(mensaje)
                tipo = solicitud.get("tipo", "DESCONOCIDO")

                print(f"\n  📡 [MONITOREO] Solicitud recibida: {tipo}")

                if tipo == "CONSULTA_PUNTUAL":
                    inter = solicitud.get("interseccion", "?")
                    datos = dict(self.motor.ultimos_datos[inter])
                    estado, _ = self.motor.evaluar(inter)
                    respuesta = {
                        "status": "OK",
                        "interseccion": inter,
                        "estado_trafico": estado,
                        "datos_actuales": datos,
                        "timestamp": timestamp_iso()
                    }

                elif tipo == "CONSULTA_HISTORICA":
                    inter = solicitud.get("interseccion", "?")
                    desde = solicitud.get("desde", "")
                    hasta = solicitud.get("hasta", "")
                    # Consultar la BD réplica local (siempre disponible)
                    try:
                        conn = sqlite3.connect("replica.db")
                        cursor = conn.cursor()
                        cursor.execute(
                            "SELECT * FROM estados_trafico WHERE interseccion = ? "
                            "AND timestamp BETWEEN ? AND ? ORDER BY timestamp DESC LIMIT 50",
                            (inter, desde, hasta)
                        )
                        filas = cursor.fetchall()
                        columnas = [desc[0] for desc in cursor.description]
                        registros = [dict(zip(columnas, fila)) for fila in filas]
                        conn.close()
                        respuesta = {
                            "status": "OK",
                            "interseccion": inter,
                            "periodo": {"desde": desde, "hasta": hasta},
                            "registros": registros,
                            "total": len(registros)
                        }
                    except Exception as e:
                        respuesta = {"status": "ERROR", "mensaje": str(e)}

                elif tipo == "FORZAR_VERDE":
                    inter = solicitud.get("interseccion", "?")
                    duracion = solicitud.get("duracion_s", 60)
                    self.motor.activar_prioridad(inter, duracion)
                    resp_sem = self.enviar_comando_semaforo(inter, "FORZAR_VERDE", "OPERADOR")
                    print(f"  🚑 PRIORIDAD ACTIVADA en {inter} por {duracion}s")
                    respuesta = {
                        "status": "OK",
                        "interseccion": inter,
                        "accion": "FORZAR_VERDE",
                        "duracion_s": duracion,
                        "respuesta_semaforo": resp_sem,
                        "timestamp": timestamp_iso()
                    }

                elif tipo == "FORZAR_ROJO":
                    inter = solicitud.get("interseccion", "?")
                    resp_sem = self.enviar_comando_semaforo(inter, "FORZAR_ROJO", "OPERADOR")
                    respuesta = {
                        "status": "OK",
                        "interseccion": inter,
                        "accion": "FORZAR_ROJO",
                        "respuesta_semaforo": resp_sem,
                        "timestamp": timestamp_iso()
                    }

                elif tipo == "CONSULTAR_ESTADOS":
                    estados = {}
                    for inter_id in self.motor.ultimos_datos:
                        estado, _ = self.motor.evaluar(inter_id)
                        datos = dict(self.motor.ultimos_datos[inter_id])
                        estados[inter_id] = {
                            "estado": estado,
                            "datos": datos
                        }
                    respuesta = {
                        "status": "OK",
                        "estados": estados,
                        "timestamp": timestamp_iso()
                    }

                elif tipo == "HEALTH_CHECK":
                    respuesta = {
                        "status": "OK",
                        "bd_principal_activa": self.bd_principal_activa,
                        "eventos_procesados": self.contador_eventos,
                        "timestamp": timestamp_iso()
                    }

                else:
                    respuesta = {"status": "ERROR", "mensaje": f"Tipo desconocido: {tipo}"}

                self.socket_rep_monitor.send_string(json.dumps(respuesta))
                print(f"  📡 [MONITOREO] Respuesta enviada: {respuesta.get('status')}")

            except Exception as e:
                try:
                    self.socket_rep_monitor.send_string(
                        json.dumps({"status": "ERROR", "mensaje": str(e)})
                    )
                except Exception:
                    pass
                print(f"  ⚠️ Error en hilo monitoreo: {e}")

    def hilo_limpieza_prioridades(self):
        """Hilo que limpia prioridades expiradas periódicamente."""
        while True:
            time.sleep(5)
            expiradas = self.motor.limpiar_prioridades_expiradas()
            for inter in expiradas:
                self.enviar_comando_semaforo(inter, "MODO_NORMAL", "SISTEMA")

    def hilo_vigilancia_sensores(self):
        """Detecta sensores que dejaron de emitir y avisa.

        Si un sensor (cámara/espira/GPS) de una intersección lleva más de
        ``self.umbral_sensor_offline`` segundos sin enviar eventos, se marca
        OFFLINE. La analítica continúa evaluando reglas con el último valor
        conocido (modo degradado). Cuando vuelve a emitir, se marca ONLINE.
        """
        print(f"  [HILO VIGILANCIA] Sensores: umbral OFFLINE = {self.umbral_sensor_offline} s\n")
        while True:
            time.sleep(5)
            ahora = time.time()
            with self.motor.lock:
                snapshot = {inter: dict(tipos)
                            for inter, tipos in self.motor.ultima_actividad.items()}
            for inter, tipos in snapshot.items():
                for tipo, t in tipos.items():
                    clave = (inter, tipo)
                    if ahora - t > self.umbral_sensor_offline:
                        if clave not in self.sensores_offline:
                            self.sensores_offline.add(clave)
                            print(f"  ⚠️ SENSOR OFFLINE: {tipo} en {inter} "
                                  f"(sin datos hace {int(ahora - t)} s). "
                                  f"Modo degradado: se usa el último valor conocido")
                    elif clave in self.sensores_offline:
                        self.sensores_offline.discard(clave)
                        print(f"  ✅ SENSOR ONLINE: {tipo} en {inter} reanudó emisión")

    def hilo_healthcheck(self):
        """Vigila a PC3 con latidos PING/PONG y conmuta a la réplica si cae.

        Cada 2 s envía un PING al puerto de health de PC3. Tras 3 latidos
        perdidos consecutivos marca la BD principal como inactiva (las escrituras
        van solo a la réplica). Cuando PC3 vuelve a responder, reanuda la
        escritura dual.
        """
        ip = self.config["network"]["monitor_ip"]
        puerto = self.config["network"]["health_port"]
        fallos = 0

        def nuevo_socket():
            s = self.context.socket(zmq.REQ)
            s.setsockopt(zmq.RCVTIMEO, 1000)
            s.setsockopt(zmq.LINGER, 0)
            s.connect(f"tcp://{ip}:{puerto}")
            return s

        sock = nuevo_socket()
        print(f"  [HILO HEALTHCHECK] Vigilando PC3 en tcp://{ip}:{puerto} (cada 2 s)\n")
        while True:
            time.sleep(2)
            try:
                sock.send_string("PING")
                sock.recv_string()
                fallos = 0
                if not self.bd_principal_activa:
                    # Recuperación: sincronizar primero, luego reanudar escritura dual
                    with self.lock_failover:
                        print("  ✅ PC3 RECUPERADO: iniciando sincronización de la BD principal...")
                        self.catch_up_principal(self.t_outage_start)
                        self.bd_principal_activa = True
                        self.t_outage_start = None
                        print("  ✅ Sincronización terminada. Reanudando escritura dual.")
            except zmq.error.Again:
                fallos += 1
                # Un socket REQ queda bloqueado tras un timeout: reconstruirlo
                sock.close()
                sock = nuevo_socket()
                if fallos >= 3 and self.bd_principal_activa:
                    with self.lock_failover:
                        self.bd_principal_activa = False
                        self.t_outage_start = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                    print("  ⚠️⚠️ PC3 NO RESPONDE (3 latidos perdidos): conmutando a la BD réplica")
                    print(f"     Inicio del periodo de caída: {self.t_outage_start}")

    def iniciar(self):
        """Arranca todos los hilos del servicio de analítica."""
        print("=" * 65)
        print("  GITU - PC2: SERVICIO DE ANALÍTICA")
        print("=" * 65)
        print(f"  SUB broker:     tcp://{self.config['network']['broker_ip']}:{self.config['network']['broker_pub_port']}")
        print(f"  REQ semáforos:  tcp://127.0.0.1:{self.config['network']['control_req_rep_port']}")
        print(f"  PUSH principal: tcp://{self.config['network']['monitor_ip']}:{self.config['network']['persist_push_pull_port']}")
        print(f"  PUSH réplica:   tcp://127.0.0.1:{self.config['network']['replica_push_pull_port']}")
        print(f"  REP monitoreo:  tcp://*:{self.config['network']['monitor_req_rep_port']}")
        print(f"  HEALTH a PC3:   tcp://{self.config['network']['monitor_ip']}:{self.config['network']['health_port']}")
        print(f"\n  Reglas activas:")
        print(f"    NORMAL:     Q < 5 AND Vp > 35 AND Cv < 20")
        print(f"    CONGESTIÓN: >=2 de [Q>=5, Vp<=35 o GPS=ALTA, Cv>=20]")
        print(f"    PRIORIDAD:  Indicación directa del operador")
        print("=" * 65 + "\n")

        # Lanzar hilos
        t_telemetria = threading.Thread(target=self.hilo_telemetria, daemon=True)
        t_monitoreo = threading.Thread(target=self.hilo_monitoreo, daemon=True)
        t_limpieza = threading.Thread(target=self.hilo_limpieza_prioridades, daemon=True)
        t_health = threading.Thread(target=self.hilo_healthcheck, daemon=True)
        t_vigilancia = threading.Thread(target=self.hilo_vigilancia_sensores, daemon=True)

        t_telemetria.start()
        t_monitoreo.start()
        t_limpieza.start()
        t_health.start()
        t_vigilancia.start()

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n[ANALÍTICA] Detenido por el usuario.")


if __name__ == "__main__":
    servicio = ServicioAnalitica()
    servicio.iniciar()
