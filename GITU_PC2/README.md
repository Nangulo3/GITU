# GITU — PC2 (Analítica + Control de semáforos + BD réplica + HealthCheck)

Esta carpeta contiene **solo los archivos que corren en PC2**.

## Rol de PC2

- Recibir la telemetría desde el broker de PC1, validar el hash de integridad y evaluar las reglas del motor de analítica.
- Controlar los semáforos (dos por intersección: fila y columna, sin amarillo).
- Mantener la **base de datos réplica** SQLite.
- Vigilar a PC3 con un **health check** automático; ante caída, escribir solo a la réplica y, al recuperar PC3, sincronizar.
- Detectar sensores caídos por timeout (modo degradado).

## Archivos

| Archivo | Descripción |
|---------|-------------|
| `init_city.json` | Configuración compartida. |
| `seguridad.py` | Verificación de hash SHA-256 que usa la analítica al recibir. |
| `inicializar_bd.py` | Crea la base de datos réplica. |
| `pc2_analitica.py` | Servicio de analítica + motor de reglas + health check + vigilancia de sensores. |
| `pc2_semaforos.py` | Control de los dos semáforos por intersección. |
| `pc2_replica_db.py` | Receptor PULL que guarda en `replica.db`. |
| `medir_desempeno.py` | Script de medición para el informe de rendimiento. |

## Requisitos

- Python 3.10+
- `pip install pyzmq`

## Configuración

Edita `init_city.json` y asegúrate de que estas IP corresponden a la realidad:
- `broker_ip` → IP de PC1.
- `analytics_ip` → IP de **esta máquina** (PC2).
- `monitor_ip` → IP de PC3.

## Crear la base de datos réplica (una sola vez)

```bash
python inicializar_bd.py replica
```

Esto crea `replica.db` en esta carpeta.

## Arranque (tres terminales, todas dentro de esta carpeta)

Importante: arrancar primero los servicios que hacen `bind` y después los que `connect`.

```bash
# Terminal 1 — Control de semáforos
python pc2_semaforos.py

# Terminal 2 — Receptor de la réplica
python pc2_replica_db.py

# Terminal 3 — Analítica (núcleo del sistema)
python pc2_analitica.py
```

## Puertos que abre PC2

| Puerto | Patrón | Quién se conecta |
|--------|--------|------------------|
| 6000 | REP (analítica) | Monitoreo de PC3 (REQ). |
| 6001 | REP (semáforos) | Analítica local (REQ). |
| 7001 | PULL (réplica) | Analítica local (PUSH). |

## Demostrar la tolerancia a fallos

En PC3 detenga `pc3_persistencia.py` con Ctrl+C. En la terminal de la analítica
de PC2 aparecerá en ~6 segundos un mensaje de conmutación a la réplica. Al
reiniciar `pc3_persistencia.py`, aparecerá el catch-up y la reanudación de la
escritura dual.

## Medir desempeño

Sigue `GUIA_PRUEBAS.md` (en la carpeta raíz del proyecto). Los comandos clave
desde aquí son:

```bash
python medir_desempeno.py bd --etiqueta E1-base --segundos 120
python medir_desempeno.py latencia INT_A1 --etiqueta E1-base --rep 10
```
