"""GITU - Integridad de mensajes (modelo de McCumber)

Firma y verifica cada evento/registro con un hash SHA-256 calculado sobre su
contenido. Es un control de INTEGRIDAD simple basado en la biblioteca estandar:
si un mensaje se altera en transito, el hash recalculado no coincide y se descarta.
"""
import hashlib
import json


def firmar(payload: dict) -> str:
    """Calcula el hash SHA-256 del payload (excluyendo el propio campo 'hash')."""
    base = {k: v for k, v in payload.items() if k != "hash"}
    cuerpo = json.dumps(base, sort_keys=True).encode()
    return hashlib.sha256(cuerpo).hexdigest()


def verificar(payload: dict) -> bool:
    """Devuelve True si el campo 'hash' coincide con el contenido del payload."""
    recibido = payload.get("hash")
    if recibido is None:
        return False
    return firmar(payload) == recibido
