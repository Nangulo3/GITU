# GITU — PC1 (Sensores + Broker)

Esta carpeta contiene **solo los archivos que corren en PC1**.

## Rol de PC1

Generar la telemetría de los 3 sensores por intersección (cámara, espira inductiva, GPS) y reenviarla al servicio de analítica de PC2 a través del broker ZeroMQ.

## Archivos

| Archivo | Descripción |
|---------|-------------|
| `init_city.json` | Configuración (IPs, puertos, cuadrícula, umbrales). |
| `seguridad.py` | Firma de integridad SHA-256 que usa el sensor antes de publicar. |
| `pc1_sensores.py` | Simulador de los 3 sensores por intersección (PUB). |
| `pc1_broker.py` | Broker ZMQ (SUB→PUB). Soporta variante multihilo. |

## Requisitos

- Python 3.10+
- `pip install pyzmq`

## Configuración

Edita `init_city.json` y asegúrate de que estas IP corresponden a la realidad:
- `broker_ip` → la IP de **esta máquina** (PC1).
- `analytics_ip` → la IP de PC2.
- `monitor_ip` → la IP de PC3.

Para pruebas en una sola máquina, las tres IP pueden quedar en `127.0.0.1`.

## Arranque (dos terminales, ambas dentro de esta carpeta)

```bash
# Terminal 1 — Broker (arrancar primero)
python pc1_broker.py

# Terminal 2 — Sensores (arrancar después de PC2 y PC3)
python pc1_sensores.py
```

### Variantes útiles

- Broker multihilo (para las pruebas comparativas):
  ```bash
  python pc1_broker.py multihilo
  ```

- Sensores con parámetros: `python pc1_sensores.py <modo> <objetivo> <periodo> <copias>`
  - Tráfico normal: `python pc1_sensores.py`
  - Forzar congestión en INT_A1: `python pc1_sensores.py congestion INT_A1`
  - Escenario E1 (1 sensor c/10 s): `python pc1_sensores.py normal None 10 1`
  - Escenario E2 (2 sensores c/5 s): `python pc1_sensores.py normal None 5 2`

## Puertos que abre PC1

| Puerto | Patrón | Destino |
|--------|--------|---------|
| 5555 | PUB (sensores) | Lo lee el broker local. |
| 5556 | PUB (broker)  | Lo lee la analítica en PC2. |
