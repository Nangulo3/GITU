"""GITU - PC1: Broker ZMQ"""
import zmq
import json
import time
import threading


def iniciar_broker():
    """Arranca el broker que retransmite telemetría de sensores a analítica."""
    with open("init_city.json") as f:
        config = json.load(f)

    context = zmq.Context()

    # Socket SUB: recibe de los sensores
    socket_sub = context.socket(zmq.SUB)
    ip_sensores = config["network"]["broker_ip"]
    puerto_sub = config["network"]["sensor_pub_port"]
    socket_sub.connect(f"tcp://{ip_sensores}:{puerto_sub}")

    # Suscribirse a los 3 tópicos de sensores
    topicos = ["SENSOR_CAMARA", "SENSOR_ESPIRA_INDUCTIVA", "SENSOR_GPS"]
    for topico in topicos:
        socket_sub.setsockopt_string(zmq.SUBSCRIBE, topico)

    # Socket PUB: reenvía hacia PC2 (analítica)
    socket_pub = context.socket(zmq.PUB)
    puerto_pub = config["network"]["broker_pub_port"]
    socket_pub.bind(f"tcp://*:{puerto_pub}")

    print("=" * 65)
    print("  GITU - PC1: BROKER ZMQ")
    print("=" * 65)
    print(f"  SUB conectado a: tcp://{ip_sensores}:{puerto_sub}")
    print(f"  PUB escuchando en: tcp://*:{puerto_pub}")
    print(f"  Tópicos suscritos: {topicos}")
    print("=" * 65)
    print("\n  Esperando eventos de sensores...\n")

    contador = 0
    while True:
        mensaje = socket_sub.recv_string()
        contador += 1

        # Reenviar exactamente igual hacia PC2
        socket_pub.send_string(mensaje)

        # Imprimir resumen (extraer tópico y sensor_id)
        partes = mensaje.split(" ", 1)
        topico = partes[0]
        try:
            datos = json.loads(partes[1])
            sensor_id = datos.get("sensor_id", "???")
            inter = datos.get("interseccion", "???")
            print(f"  [{contador:05d}] {topico:30s} | {sensor_id:8s} | {inter} -> REENVIADO")
        except json.JSONDecodeError:
            print(f"  [{contador:05d}] {topico} -> REENVIADO (formato desconocido)")


def iniciar_broker_multihilo():
    """
    Versión multihilo del broker para las pruebas de rendimiento.
    Usa un hilo por tópico de sensor para procesamiento en paralelo.
    """
    with open("init_city.json") as f:
        config = json.load(f)

    context = zmq.Context()

    # Socket SUB: recibe de los sensores
    socket_sub = context.socket(zmq.SUB)
    ip_sensores = config["network"]["broker_ip"]
    puerto_sub = config["network"]["sensor_pub_port"]
    socket_sub.connect(f"tcp://{ip_sensores}:{puerto_sub}")

    topicos = ["SENSOR_CAMARA", "SENSOR_ESPIRA_INDUCTIVA", "SENSOR_GPS"]
    for topico in topicos:
        socket_sub.setsockopt_string(zmq.SUBSCRIBE, topico)

    # Socket PUB: reenvía hacia PC2
    socket_pub = context.socket(zmq.PUB)
    puerto_pub = config["network"]["broker_pub_port"]
    socket_pub.bind(f"tcp://*:{puerto_pub}")

    # Cola compartida segura entre hilos
    import queue
    cola_mensajes = queue.Queue()

    def hilo_receptor():
        """Hilo que recibe mensajes de sensores y los pone en la cola."""
        while True:
            mensaje = socket_sub.recv_string()
            cola_mensajes.put(mensaje)

    def hilo_reenviador():
        """Hilo que toma mensajes de la cola y los reenvía."""
        contador = 0
        while True:
            mensaje = cola_mensajes.get()
            socket_pub.send_string(mensaje)
            contador += 1
            partes = mensaje.split(" ", 1)
            topico = partes[0]
            try:
                datos = json.loads(partes[1])
                sensor_id = datos.get("sensor_id", "???")
                inter = datos.get("interseccion", "???")
                print(f"  [MT-{contador:05d}] {topico:30s} | {sensor_id:8s} | {inter} -> REENVIADO")
            except Exception:
                print(f"  [MT-{contador:05d}] {topico} -> REENVIADO")

    print("=" * 65)
    print("  GITU - PC1: BROKER ZMQ (MODO MULTIHILO)")
    print("=" * 65)
    print(f"  SUB conectado a: tcp://{ip_sensores}:{puerto_sub}")
    print(f"  PUB escuchando en: tcp://*:{puerto_pub}")
    print("=" * 65 + "\n")

    # Lanzar hilos
    t_receptor = threading.Thread(target=hilo_receptor, daemon=True)
    t_reenviador = threading.Thread(target=hilo_reenviador, daemon=True)
    t_receptor.start()
    t_reenviador.start()

    # Mantener vivo el hilo principal
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[BROKER MT] Detenido.")


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "multihilo":
        iniciar_broker_multihilo()
    else:
        iniciar_broker()
