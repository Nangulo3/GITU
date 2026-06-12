"""GITU - PC2: Control de Semáforos

Cada intersección tiene DOS semáforos coordinados: uno para el sentido de la
fila (SEM_FILA) y otro para el de la columna (SEM_COLUMNA). Como las vías son de
un solo sentido y no se usa luz amarilla, ambos están siempre en estados
opuestos: cuando uno está en VERDE el otro está en ROJO.
"""
import zmq
import json
import time
import threading
from datetime import datetime, timezone


def timestamp_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class ControlSemaforos:
    """Administra los dos semáforos de cada intersección de la cuadrícula."""

    def __init__(self, config):
        self.config = config
        self.semaforos = {}
        self.lock = threading.Lock()
        self._inicializar_semaforos()

    def _inicializar_semaforos(self):
        """Crea el par de semáforos (fila/columna) de cada intersección."""
        rows = self.config["city_grid"]["row_labels"]
        cols = self.config["city_grid"]["col_labels"]
        for r in rows:
            for c in cols:
                inter_id = f"INT_{r}{c}"
                self.semaforos[inter_id] = {
                    "fase": "FILA_VERDE",   # FILA_VERDE | COLUMNA_VERDE
                    "modo": "NORMAL",       # NORMAL | CONGESTION | PRIORIDAD
                    "ciclo_verde_s": self.config["semaforos"]["ciclo_normal_verde_s"],
                    "ultimo_cambio": timestamp_iso(),
                    "t_cambio": time.time(),
                }

    @staticmethod
    def _luces(sem):
        """Devuelve (estado_fila, estado_columna) según la fase actual."""
        if sem["fase"] == "FILA_VERDE":
            return "VERDE", "ROJO"
        return "ROJO", "VERDE"

    def _respuesta(self, interseccion, sem):
        fila, columna = self._luces(sem)
        return {
            "status": "ACK",
            "interseccion": interseccion,
            "fase": sem["fase"],
            "sem_fila": fila,
            "sem_columna": columna,
            "modo": sem["modo"],
            "ciclo_verde_s": sem["ciclo_verde_s"],
            "timestamp": timestamp_iso(),
        }

    def procesar_comando(self, comando):
        """
        Procesa un comando de cambio de semáforo.
        Acciones soportadas:
          - FORZAR_VERDE: prioriza el eje de la fila (fila VERDE / columna ROJO)
          - FORZAR_ROJO: pone la fila en ROJO (columna VERDE)
          - EXTENDER_VERDE: extiende el verde del eje activo por congestión
          - MODO_NORMAL: restaura la alternancia normal
          - CONSULTAR_ESTADO: devuelve el estado actual
        """
        interseccion = comando.get("interseccion", "DESCONOCIDA")
        accion = comando.get("accion", "DESCONOCIDA")

        with self.lock:
            if interseccion not in self.semaforos:
                return {
                    "status": "ERROR",
                    "mensaje": f"Intersección {interseccion} no existe",
                    "timestamp": timestamp_iso(),
                }

            sem = self.semaforos[interseccion]

            if accion == "FORZAR_VERDE":
                sem["fase"] = "FILA_VERDE"
                sem["modo"] = "PRIORIDAD"
                sem["ciclo_verde_s"] = self.config["semaforos"]["ciclo_prioridad_verde_s"]

            elif accion == "FORZAR_ROJO":
                sem["fase"] = "COLUMNA_VERDE"
                sem["modo"] = "PRIORIDAD"
                sem["ciclo_verde_s"] = self.config["semaforos"]["ciclo_prioridad_verde_s"]

            elif accion == "EXTENDER_VERDE":
                sem["modo"] = "CONGESTION"
                sem["ciclo_verde_s"] = self.config["semaforos"]["ciclo_congestion_verde_s"]

            elif accion == "MODO_NORMAL":
                sem["modo"] = "NORMAL"
                sem["ciclo_verde_s"] = self.config["semaforos"]["ciclo_normal_verde_s"]

            elif accion == "CONSULTAR_ESTADO":
                pass

            else:
                return {
                    "status": "ERROR",
                    "mensaje": f"Acción desconocida: {accion}",
                    "timestamp": timestamp_iso(),
                }

            sem["ultimo_cambio"] = timestamp_iso()
            sem["t_cambio"] = time.time()
            fila, columna = self._luces(sem)
            print(f"  🚦 [{interseccion}] {accion} -> FILA={fila} / COLUMNA={columna} "
                  f"(modo {sem['modo']}, verde {sem['ciclo_verde_s']}s)")
            return self._respuesta(interseccion, sem)

    def obtener_todos_los_estados(self):
        """Retorna el estado (ambas luces) de todas las intersecciones."""
        with self.lock:
            estados = {}
            for inter_id, sem in self.semaforos.items():
                fila, columna = self._luces(sem)
                estados[inter_id] = {
                    "fase": sem["fase"],
                    "sem_fila": fila,
                    "sem_columna": columna,
                    "modo": sem["modo"],
                }
            return estados


def ciclo_automatico(control):
    """
    Alterna automáticamente la fase (fila/columna) de las intersecciones en modo
    NORMAL cada ciclo_verde_s segundos. En modos CONGESTION/PRIORIDAD no alterna
    hasta que la analítica restaure MODO_NORMAL.
    """
    while True:
        time.sleep(1)
        ahora = time.time()
        with control.lock:
            for inter_id, sem in control.semaforos.items():
                if sem["modo"] != "NORMAL":
                    continue
                if ahora - sem["t_cambio"] >= sem["ciclo_verde_s"]:
                    sem["fase"] = "COLUMNA_VERDE" if sem["fase"] == "FILA_VERDE" else "FILA_VERDE"
                    sem["ultimo_cambio"] = timestamp_iso()
                    sem["t_cambio"] = ahora
                    fila, columna = ControlSemaforos._luces(sem)
                    print(f"  🔄 [{inter_id}] ciclo normal -> FILA={fila} / COLUMNA={columna}")


def iniciar_servicio_semaforos():
    """Arranca el servicio de control de semáforos."""
    with open("init_city.json") as f:
        config = json.load(f)

    control = ControlSemaforos(config)

    context = zmq.Context()
    socket_rep = context.socket(zmq.REP)
    puerto = config["network"]["control_req_rep_port"]
    socket_rep.bind(f"tcp://*:{puerto}")

    print("=" * 65)
    print("  GITU - PC2: SERVICIO DE CONTROL DE SEMÁFOROS")
    print("=" * 65)
    print(f"  Puerto REP: {puerto}")
    print(f"  Intersecciones: {list(control.semaforos.keys())}")
    print(f"  Dos semáforos por intersección (FILA / COLUMNA), solo Verde/Rojo")
    print(f"  Ciclo normal: {config['semaforos']['ciclo_normal_verde_s']}s por fase")
    print("=" * 65)
    print("\n  Esperando comandos del servicio de analítica...\n")

    # Iniciar hilo del ciclo automático
    t_ciclo = threading.Thread(target=ciclo_automatico, args=(control,), daemon=True)
    t_ciclo.start()

    while True:
        mensaje = socket_rep.recv_string()
        try:
            comando = json.loads(mensaje)
            print(f"\n  << Comando recibido: {comando}")
            respuesta = control.procesar_comando(comando)
            socket_rep.send_string(json.dumps(respuesta))
            print(f"  >> Respuesta enviada: {respuesta['status']}")
        except json.JSONDecodeError:
            error = {"status": "ERROR", "mensaje": "JSON inválido"}
            socket_rep.send_string(json.dumps(error))
            print(f"  ⚠️ Error: JSON inválido recibido")


if __name__ == "__main__":
    iniciar_servicio_semaforos()
