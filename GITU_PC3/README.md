# GITU — PC3 (BD principal + Monitoreo/Operador)

Esta carpeta contiene **solo los archivos que corren en PC3**.

## Rol de PC3

- Mantener la **base de datos principal** SQLite (`trafico.db`).
- Responder los latidos del health check enviados por PC2.
- Ofrecer al operador un menú interactivo para consultas e indicaciones directas (forzar verde/rojo, ola verde para ambulancia).

## Archivos

| Archivo | Descripción |
|---------|-------------|
| `init_city.json` | Configuración compartida. |
| `inicializar_bd.py` | Crea la base de datos principal. |
| `pc3_persistencia.py` | Receptor PULL que guarda en `trafico.db` + hilo REP que responde el health check. |
| `pc3_monitoreo.py` | Menú interactivo del operador (REQ → analítica en PC2). |

## Requisitos

- Python 3.10+
- `pip install pyzmq`

## Configuración

Edita `init_city.json` y asegúrate de que estas IP corresponden a la realidad:
- `broker_ip` → IP de PC1.
- `analytics_ip` → IP de PC2.
- `monitor_ip` → IP de **esta máquina** (PC3).

## Crear la base de datos principal (una sola vez)

```bash
python inicializar_bd.py
```

Esto crea `trafico.db` en esta carpeta.

## Arranque (dos terminales, ambas dentro de esta carpeta)

```bash
# Terminal 1 — Persistencia + Health Check (arrancar PRIMERO de todo el sistema)
python pc3_persistencia.py

# Terminal 2 — Monitoreo del operador (arrancar al final, cuando todo lo demás está vivo)
python pc3_monitoreo.py
```

## Puertos que abre PC3

| Puerto | Patrón | Quién se conecta |
|--------|--------|------------------|
| 7000 | PULL (persistencia) | Analítica de PC2 (PUSH). |
| 7002 | REP (health)        | HealthCheck de PC2 (REQ). |

## Menú del operador

Al ejecutar `pc3_monitoreo.py` aparece un menú con:

1. Consulta puntual (estado actual de una intersección).
2. Consulta histórica (lee de la réplica en PC2).
3. Forzar VERDE (ola verde, ambulancia).
4. Forzar ROJO.
5. Estado de todas las intersecciones.
6. Health Check del sistema (muestra si la BD principal está activa).
0. Salir.

## Demostrar la caída de PC3

Detener `pc3_persistencia.py` con Ctrl+C. La analítica de PC2 detecta la
caída a los ~6 s (3 latidos perdidos) y conmuta sus escrituras a la réplica.
Al reiniciar `pc3_persistencia.py`, PC2 ejecuta el catch-up (copia los
registros del periodo de caída) y reanuda la escritura dual.
