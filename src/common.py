"""Configuración y utilidades compartidas para cliente y trabajadores RabbitMQ."""

from __future__ import annotations

import os
import time
import pika

# Parámetros de conexión leídos desde variables de entorno (con valores por defecto locales)
DEFAULT_HOST = os.getenv("RABBITMQ_HOST", "localhost")
DEFAULT_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
DEFAULT_USER = os.getenv("RABBITMQ_USER", "alumno")
DEFAULT_PASS = os.getenv("RABBITMQ_PASS", "laboratorio123")

# Nombres de las colas compartidas: una para enviar tareas y otra para devolver resultados
TASK_QUEUE = os.getenv("TASK_QUEUE", "cola_calificaciones_tareas")
RESULT_QUEUE = os.getenv("RESULT_QUEUE", "cola_calificaciones_resultados")

# Reglas del problema de Calificaciones (escala chilena 1.0 a 7.0, aprobación desde 4.0)
NOTA_MINIMA = 1.0
NOTA_MAXIMA = 7.0
NOTA_APROBACION_DEFAULT = 4.0


def create_connection(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    user: str = DEFAULT_USER,
    password: str = DEFAULT_PASS,
    retries: int = 12,
    retry_delay: float = 2.0,
) -> pika.BlockingConnection:
    """Crea una conexión bloqueante a RabbitMQ con reintentos."""
    # Prepara usuario y contraseña para autenticarse en el servidor RabbitMQ
    credentials = pika.PlainCredentials(user, password)
    # Configura la conexión AMQP con heartbeat de 30s para detectar nodos caídos
    params = pika.ConnectionParameters(
        host=host,
        port=port,
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=30,
    )

    # Reintenta conectarse varias veces por si RabbitMQ todavía está iniciando
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            # Abre y devuelve la conexión activa con el broker
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError as exc:
            # Guarda el error y espera unos segundos antes del siguiente intento
            last_error = exc
            print(
                f"[RabbitMQ] Intento {attempt}/{retries} fallido al conectar a "
                f"{host}:{port}. Reintentando en {retry_delay:.1f}s..."
            )
            time.sleep(retry_delay)

    # Si fallan todos los intentos, lanza un error claro indicando host y puerto
    raise RuntimeError(
        f"No se pudo conectar a RabbitMQ en {host}:{port} tras {retries} intentos."
    ) from last_error


def declare_queues(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    """Declara las colas durables de tareas y resultados."""
    # durable=True hace que las colas sobrevivan si RabbitMQ se reinicia
    channel.queue_declare(queue=TASK_QUEUE, durable=True)
    channel.queue_declare(queue=RESULT_QUEUE, durable=True)
