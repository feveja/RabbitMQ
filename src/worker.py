"""Trabajador (Worker) para el procesamiento distribuido de calificaciones con RabbitMQ."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
import signal
import socket
import time
from typing import Any

import pika

from common import (
    DEFAULT_HOST,
    DEFAULT_PASS,
    DEFAULT_PORT,
    DEFAULT_USER,
    NOTA_APROBACION_DEFAULT,
    NOTA_MAXIMA,
    NOTA_MINIMA,
    RESULT_QUEUE,
    TASK_QUEUE,
    create_connection,
    declare_queues,
)


def procesar_calificaciones(notas: list[Any], nota_aprobacion: float) -> dict[str, Any]:
    """Valida las notas (1.0 a 7.0) y calcula los indicadores solicitados."""
    # Verifica que se haya recibido una lista con al menos una nota
    if not isinstance(notas, list) or len(notas) == 0:
        raise ValueError("El lote de notas debe ser una lista no vacía.")

    # Recorre y valida cada nota antes de calcular resultados
    notas_validas: list[float] = []
    for idx, valor in enumerate(notas):
        # Rechaza valores que no sean números (en Python bool hereda de int, por eso se excluye)
        if isinstance(valor, bool) or not isinstance(valor, (int, float)):
            raise ValueError(f"Registro inválido en posición {idx}: {valor!r} no es numérico.")
        nota = float(valor)
        # Rechaza notas fuera del rango permitido [1.0, 7.0]
        if nota < NOTA_MINIMA or nota > NOTA_MAXIMA:
            raise ValueError(
                f"Nota fuera de rango en posición {idx}: {nota} "
                f"(debe estar entre {NOTA_MINIMA} y {NOTA_MAXIMA})."
            )
        notas_validas.append(nota)

    # Calcula los 4 indicadores pedidos por la Opción 3 (Calificaciones)
    cantidad = len(notas_validas)
    promedio = round(sum(notas_validas) / cantidad, 2)
    aprobados = sum(1 for n in notas_validas if n >= nota_aprobacion)
    porcentaje_aprobados = round((aprobados / cantidad) * 100.0, 2)

    return {
        "cantidad_notas": cantidad,
        "promedio": promedio,
        "cantidad_aprobados": aprobados,
        "porcentaje_aprobados": porcentaje_aprobados,
        "nota_aprobacion": nota_aprobacion,
    }


def main() -> None:
    # Obtiene el ID del trabajador y el retardo simulado desde variables de entorno
    default_worker_id = os.getenv("WORKER_ID", f"{socket.gethostname()}-{os.getpid()}")
    default_delay = float(os.getenv("PROCESSING_DELAY", "0.0"))

    # Configura los parámetros opcionales de línea de comandos
    parser = argparse.ArgumentParser(
        description="Trabajador RabbitMQ para el problema de Calificaciones."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help="Host o IP de RabbitMQ")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Puerto AMQP de RabbitMQ")
    parser.add_argument("--user", default=DEFAULT_USER, help="Usuario de RabbitMQ")
    parser.add_argument("--password", default=DEFAULT_PASS, help="Contraseña de RabbitMQ")
    parser.add_argument(
        "--worker-id",
        default=default_worker_id,
        help="Identificador único del trabajador",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=default_delay,
        help="Pausa simulada en segundos al procesar cada tarea (útil para pruebas de concurrencia y fallos)",
    )
    args = parser.parse_args()

    # Abre conexión con RabbitMQ, crea un canal y asegura que existan ambas colas
    connection = create_connection(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
    )
    channel = connection.channel()
    declare_queues(channel)

    # Despacho justo (fair dispatch): cada trabajador recibe solo 1 tarea sin confirmar a la vez
    channel.basic_qos(prefetch_count=1)

    # Maneja señales de detención limpia (Ctrl+C o docker stop) para dejar de consumir ordenadamente
    def handle_shutdown(signum: int, _frame: Any) -> None:
        print(f"\n[{args.worker_id}] Señal {signum} recibida. Deteniendo trabajador...")
        if channel.is_open:
            connection.add_callback_threadsafe(channel.stop_consuming)

    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    # Función que se ejecuta automáticamente cada vez que llega una tarea desde la cola
    def on_message(
        ch: pika.adapters.blocking_connection.BlockingChannel,
        method: pika.spec.Basic.Deliver,
        _properties: pika.spec.BasicProperties,
        body: bytes,
    ) -> None:
        # Marca el tiempo de inicio para medir cuánto tarda esta tarea
        inicio = time.perf_counter()
        task_id = "desconocido"
        # method.redelivered es True si la tarea fue reencolada tras la caída de otro trabajador
        reentregada = bool(method.redelivered)
        etiqueta_reentrega = " [REENTREGADA]" if reentregada else ""

        try:
            # Decodifica el mensaje JSON recibido y extrae el ID, las notas y el umbral
            payload = json.loads(body.decode("utf-8"))
            task_id = str(payload.get("task_id", "desconocido"))
            notas = payload.get("notas")
            nota_aprobacion = float(payload.get("nota_aprobacion", NOTA_APROBACION_DEFAULT))

            total_recibidas = len(notas) if isinstance(notas, list) else 0
            print(
                f"[{args.worker_id}] <- Tarea recibida: {task_id}{etiqueta_reentrega} "
                f"({total_recibidas} notas, umbral >= {nota_aprobacion})"
            )

            # Pausa opcional para simular carga de cómputo y facilitar pruebas de paralelismo/fallos
            if args.delay > 0:
                time.sleep(args.delay)

            # Valida y calcula los indicadores de calificaciones
            resultado = procesar_calificaciones(notas, nota_aprobacion)
            duracion = round(time.perf_counter() - inicio, 4)

            # Construye el mensaje JSON de respuesta exitosa con metadatos del trabajador
            respuesta = {
                "task_id": task_id,
                "worker_id": args.worker_id,
                "host": socket.gethostname(),
                "redelivered": reentregada,
                "status": "ok",
                "resultado": resultado,
                "error": None,
                "tiempo_procesamiento_s": duracion,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            }
            print(
                f"[{args.worker_id}] -> Tarea procesada: {task_id}{etiqueta_reentrega} | "
                f"Notas: {resultado['cantidad_notas']} | "
                f"Promedio: {resultado['promedio']:.2f} | "
                f"Aprobados: {resultado['cantidad_aprobados']} "
                f"({resultado['porcentaje_aprobados']:.2f}%) | "
                f"Tiempo: {duracion:.3f}s"
            )
        except Exception as exc:
            # Si hay error de formato o notas inválidas, no se cae el worker: informa el error al cliente
            duracion = round(time.perf_counter() - inicio, 4)
            respuesta = {
                "task_id": task_id,
                "worker_id": args.worker_id,
                "host": socket.gethostname(),
                "redelivered": reentregada,
                "status": "error",
                "resultado": None,
                "error": str(exc),
                "tiempo_procesamiento_s": duracion,
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            }
            print(f"[{args.worker_id}] !! Error procesando tarea {task_id}: {exc}")

        # Publica la respuesta (OK o error) en la cola de resultados de forma persistente
        ch.basic_publish(
            exchange="",
            routing_key=RESULT_QUEUE,
            body=json.dumps(respuesta, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
            ),
            mandatory=True,
        )
        # Confirma manualmente (ACK) a RabbitMQ que la tarea ya fue completada y respondida
        # Si el worker muere antes de esta línea, RabbitMQ reencola la tarea para otro worker
        ch.basic_ack(delivery_tag=method.delivery_tag)

    print(
        f"[{args.worker_id}] Conectado a RabbitMQ ({args.host}:{args.port}). "
        f"Esperando tareas en '{TASK_QUEUE}' (delay={args.delay}s)..."
    )
    # Suscribe el trabajador a la cola de tareas con confirmación manual (auto_ack=False)
    channel.basic_consume(queue=TASK_QUEUE, on_message_callback=on_message, auto_ack=False)

    # Inicia el bucle infinito de escucha hasta recibir señal de salida o Ctrl+C
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print(f"\n[{args.worker_id}] Interrupción por teclado. Cerrando conexión...")
    finally:
        # Asegura cerrar ordenadamente la conexión con RabbitMQ al terminar
        if connection.is_open:
            connection.close()
        print(f"[{args.worker_id}] Trabajador finalizado.")


if __name__ == "__main__":
    main()
