# GITU — Gestión Inteligente de Tráfico Urbano

**Segunda entrega — Proyecto Introducción a Sistemas Distribuidos**
Pontificia Universidad Javeriana · Período 2026-10

Integrantes: Andres Doncel Martinez · Nicolas Angulo Forero · Santiago Martinez Lopez

---

## 1. Qué es

Plataforma distribuida que simula la gestión del tráfico de una ciudad
representada como una cuadrícula de intersecciones. Sensores generan
telemetría, un servicio de analítica detecta congestión mediante reglas y
controla los semáforos, y la información se persiste de forma redundante en
dos bases de datos SQLite. Comunicación con **ZeroMQ**.

## 2. Contenido de esta entrega

| Carpeta / archivo | Qué es |
|---|---|
| `GITU_PC1/` | Código que corre en PC1: sensores + broker ZeroMQ |
| `GITU_PC2/` | Código que corre en PC2: analítica + control de semáforos + BD réplica + health check |
| `GITU_PC3/` | Código que corre en PC3: BD principal + monitoreo / operador |
| `README.md` | Este archivo: guía general de ejecución |
| `GITU_entrega2.pdf` | Documento del proyecto (lo agrega el estudiante antes de empacar) |
| `GITU_pruebas.pdf` | Informe de rendimiento (lo agrega el estudiante antes de empacar) |

Cada carpeta `GITU_PCx/` trae su propio `README.md` con los comandos
específicos de ese nodo.

## 3. Arquitectura sobre 3 máquinas

| Nodo | SO sugerido | Rol | IP ejemplo |
|------|------------|-----|------------|
| PC1 | Windows | Sensores + Broker ZMQ | `192.168.1.10` |
| PC2 | Arch Linux | Analítica + Control + Réplica + HealthCheck | `192.168.1.11` |
| PC3 | Windows | BD Principal + Monitoreo + Operador | `192.168.1.12` |

Patrones de comunicación:

```
Sensores --PUB/SUB :5555--> Broker --PUB/SUB :5556--> Analítica
                                                           |
                              REQ/REP :6001 -> Control de Semáforos
                              PUSH/PULL :7001 -> BD Réplica (PC2)
                              PUSH/PULL :7000 -> BD Principal (PC3)
Monitoreo --REQ/REP :6000--> Analítica
HealthCheck (PC2) --REQ/REP :7002--> PC3 (PING/PONG)
```

## 4. Requisitos

- Python 3.10+
- Única dependencia externa: `pyzmq`

```bash
pip install pyzmq
```

Todo lo demás es biblioteca estándar (`sqlite3`, `json`, `threading`, `hashlib`).

## 5. Configuración (una vez en cada máquina)

En cada PC, abrir `init_city.json` y poner las tres IP reales:

```json
"network": {
    "broker_ip":    "192.168.1.10",
    "analytics_ip": "192.168.1.11",
    "monitor_ip":   "192.168.1.12",
    ...
}
```

> Para probar todo en **una sola máquina** (modo local), poner las tres en
> `127.0.0.1` o en la IP local del equipo.

## 6. Crear las bases de datos (una sola vez)

```bash
# En PC3, dentro de GITU_PC3/
python inicializar_bd.py            # crea trafico.db

# En PC2, dentro de GITU_PC2/
python inicializar_bd.py replica    # crea replica.db
```

## 7. Orden de arranque (7 procesos)

Cada proceso en su propia terminal. **Importante el orden**: primero los que
hacen `bind`, después los que `connect`.

```bash
# 1) PC3 — persistencia principal + health check (BIND)
cd GITU_PC3
python pc3_persistencia.py

# 2) PC2 — control de semáforos (BIND)
cd GITU_PC2
python pc2_semaforos.py

# 3) PC2 — BD réplica (BIND)
cd GITU_PC2
python pc2_replica_db.py

# 4) PC2 — analítica (núcleo del sistema, BIND + CONNECT)
cd GITU_PC2
python pc2_analitica.py

# 5) PC1 — broker (CONNECT + BIND)
cd GITU_PC1
python pc1_broker.py

# 6) PC1 — sensores (BIND)
cd GITU_PC1
python pc1_sensores.py

# 7) PC3 — monitoreo del operador (menú interactivo)
cd GITU_PC3
python pc3_monitoreo.py
```

## 8. Funcionalidad clave

- **Tres sensores por intersección:** cámara (cola Q y velocidad Vp), espira inductiva (conteo Cv) y GPS (nivel + Vp).
- **Tres reglas (correlación de los 3 sensores):**
  - Normal: `Q < 5 AND Vp > 35 AND Cv < 20`.
  - Congestión: al menos 2 de `{Q≥5, Vp≤35 o GPS=ALTA, Cv≥20}` → extiende verde.
  - Prioridad: indicación directa del operador (ambulancia) → fuerza verde.
- **Dos semáforos por intersección** (fila/columna), siempre opuestos, solo Verde/Rojo (sin amarillo).
- **Integridad SHA-256** por mensaje (módulo `seguridad.py`).
- **Persistencia dual:** la analítica escribe a la réplica y a la principal por PUSH/PULL.

## 9. Tolerancia a fallos

### 9.1 Caída de PC3 (BD principal y monitoreo)
1. Detener `pc3_persistencia.py` (Ctrl+C).
2. En ~6 s (3 latidos perdidos del health check), la analítica conmuta sus escrituras **solo a la réplica**.
3. El sistema sigue operando sin interrupciones (semáforos siguen cambiando, consultas históricas se atienden desde la réplica).
4. Al reiniciar `pc3_persistencia.py`, la analítica:
   - Ejecuta un **catch-up**: copia los registros del periodo de caída desde la réplica a la principal.
   - **Reanuda la escritura dual** (réplica + principal).

### 9.2 Caída de un nodo sensor
Un hilo de vigilancia detecta cuando un sensor lleva más de 30 s sin emitir,
lo marca como `OFFLINE` y la analítica continúa en **modo degradado**
usando el último valor conocido. Cuando el sensor vuelve a emitir, se marca
como `ONLINE`.

## 10. Demostraciones rápidas

```bash
# Tráfico normal en todas las intersecciones (default)
python pc1_sensores.py

# Forzar congestión en una intersección
python pc1_sensores.py congestion INT_A1

# Forzar congestión con periodo de 2 s
python pc1_sensores.py congestion INT_A1 2

# Operador: 
en pc3_monitoreo.py, opción 3 (Forzar VERDE) - simula ola verde para ambulancia
```



## 12. apagar todos los programas: 

Get-Process python,powershell | Stop-Process
