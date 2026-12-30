"""Cliente para publicar tareas de calificaciones en RabbitMQ y reunir los resultados."""

from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import random
import time
import uuid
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


def generar_tareas(
    num_tasks: int,
    records_per_task: int,
    nota_aprobacion: float,
    seed: int | None = None,
) -> list[dict[str, Any]]:
    """Genera lotes ficticios de calificaciones entre 1.0 y 7.0."""
    rng = random.Random(seed)
    # Genera un sufijo aleatorio de 6 caracteres para distinguir esta ejecución de corridas anteriores
    run_id = uuid.uuid4().hex[:6]
    tareas: list[dict[str, Any]] = []

    for i in range(1, num_tasks + 1):
        # Crea un identificador único combinando número de tarea y run_id (ej. T001-e6d72c)
        task_id = f"T{i:03d}-{run_id}"
        notas = [round(rng.uniform(NOTA_MINIMA, NOTA_MAXIMA), 1) for _ in range(records_per_task)]
        tareas.append(
            {
                "task_id": task_id,
                "nota_aprobacion": nota_aprobacion,
                "notas": notas,
            }
        )

    return tareas


def cargar_tareas_desde_archivo(ruta: str) -> list[dict[str, Any]]:
    """Carga lotes de tareas desde un JSON y les asigna un sufijo único de ejecución."""
    # Lee y valida que el archivo JSON contenga una lista con tareas
    raw = json.loads(Path(ruta).read_text(encoding="utf-8"))
    if not isinstance(raw, list) or len(raw) == 0:
        raise ValueError("El archivo de datos debe contener una lista no vacía de tareas.")

    # Sufijo único para esta corrida, evitando mezclar resultados con ejecuciones previas
    run_id = uuid.uuid4().hex[:6]
    tareas: list[dict[str, Any]] = []
    for idx, item in enumerate(raw, start=1):
        base_id = str(item.get("task_id", f"T{idx:03d}"))
        tareas.append(
            {
                "task_id": f"{base_id}-{run_id}",
                "base_task_id": base_id,
                "nota_aprobacion": float(item.get("nota_aprobacion", NOTA_APROBACION_DEFAULT)),
                "notas": item.get("notas", []),
            }
        )
    return tareas


def imprimir_resumen(
    orden_tareas: list[str],
    resultados: dict[str, dict[str, Any]],
    duplicados: int,
    tiempo_total_s: float,
) -> None:
    """Muestra en consola el resumen final de resultados, trabajadores y errores."""
    print("\n" + "=" * 96)
    print("RESUMEN FINAL DE PROCESAMIENTO DE CALIFICACIONES")
    print("=" * 96)

    # Encabezado de la tabla de resultados
    header = (
        f"{'Task ID':<15} {'Trabajador':<16} {'Estado':<8} "
        f"{'Notas':>6} {'Promedio':>9} {'Aprob.':>7} {'% Aprob.':>9} {'Reent.':>7}"
    )
    print(header)
    print("-" * 96)

    conteo_trabajadores: Counter[str] = Counter()
    errores: list[tuple[str, str]] = []
    completadas_ok = 0

    # Recorre las tareas en el orden original en que fueron enviadas
    for task_id in orden_tareas:
        res = resultados.get(task_id)
        # Si no llegó respuesta antes del tiempo límite, se marca como TIMEOUT
        if res is None:
            print(
                f"{task_id:<15} {'-':<16} {'TIMEOUT':<8} "
                f"{'-':>6} {'-':>9} {'-':>7} {'-':>9} {'-':>7}"
            )
            errores.append((task_id, "No se recibió respuesta dentro del tiempo límite."))
            continue

        # Suma la participación del trabajador que resolvió esta tarea
        worker_id = str(res.get("worker_id", "desconocido"))
        conteo_trabajadores[worker_id] += 1
        status = str(res.get("status", "error"))
        reent = "SI" if res.get("redelivered") else "NO"

        # Muestra la fila según si la tarea terminó bien (OK) o con error de validación (ERROR)
        if status == "ok" and isinstance(res.get("resultado"), dict):
            completadas_ok += 1
            r = res["resultado"]
            print(
                f"{task_id:<15} {worker_id:<16} {'OK':<8} "
                f"{r['cantidad_notas']:>6} {r['promedio']:>9.2f} "
                f"{r['cantidad_aprobados']:>7} {r['porcentaje_aprobados']:>8.2f}% {reent:>7}"
            )
        else:
            err_msg = str(res.get("error", "Error desconocido"))
            print(
                f"{task_id:<15} {worker_id:<16} {'ERROR':<8} "
                f"{'-':>6} {'-':>9} {'-':>7} {'-':>9} {reent:>7}"
            )
            errores.append((task_id, err_msg))

    # Totales globales de la corrida
    print("-" * 96)
    print(f"Tareas enviadas       : {len(orden_tareas)}")
    print(f"Tareas completadas OK : {completadas_ok}")
    print(f"Tareas con error      : {len(errores)}")
    print(f"Resultados duplicados : {duplicados}")
    print(f"Tiempo total          : {tiempo_total_s:.3f} s")

    # Muestra cuántas tareas procesó cada trabajador
    print("\nParticipación por trabajador:")
    if conteo_trabajadores:
        for worker_id, count in sorted(conteo_trabajadores.items()):
            print(f"  - {worker_id}: {count} tarea(s)")
    else:
        print("  - Ningún trabajador devolvió resultados.")

    # Si hubo errores o timeouts, imprime su detalle al final
    if errores:
        print("\nDetalle de errores:")
        for task_id, err_msg in errores:
            print(f"  - {task_id}: {err_msg}")

    print("=" * 96)


def main() -> None:
    # Define los argumentos de línea de comandos del cliente
    parser = argparse.ArgumentParser(
        description="Cliente RabbitMQ para el problema de Calificaciones."
    )
    parser.add_argument("--host", default=DEFAULT_HOST, help="Host o IP de RabbitMQ")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Puerto AMQP de RabbitMQ")
    parser.add_argument("--user", default=DEFAULT_USER, help="Usuario de RabbitMQ")
    parser.add_argument("--password", default=DEFAULT_PASS, help="Contraseña de RabbitMQ")
    parser.add_argument(
        "--input",
        default=None,
        help="Archivo JSON con tareas de prueba (ej. data/tareas_prueba.json)",
    )
    parser.add_argument(
        "--tasks",
        type=int,
        default=10,
        help="Cantidad de tareas a generar si no se usa --input (por defecto: 10)",
    )
    parser.add_argument(
        "--records",
        type=int,
        default=100,
        help="Cantidad de notas (1.0 a 7.0) por tarea si no se usa --input (por defecto: 100)",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=NOTA_APROBACION_DEFAULT,
        help="Nota mínima de aprobación (por defecto: 4.0)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Semilla aleatoria opcional para repetir exactamente los mismos datos",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Tiempo máximo en segundos esperando resultados",
    )
    parser.add_argument(
        "--publish-only",
        action="store_true",
        help="Solo publica las tareas en la cola sin esperar resultados",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Ruta opcional para guardar un JSON con el resumen y resultados de la ejecución",
    )
    args = parser.parse_args()

    # Carga las tareas desde archivo JSON o las genera en memoria si no se pasó --input
    if args.input:
        tareas = cargar_tareas_desde_archivo(args.input)
        origen = f"archivo '{args.input}'"
    else:
        tareas = generar_tareas(
            num_tasks=args.tasks,
            records_per_task=args.records,
            nota_aprobacion=args.threshold,
            seed=args.seed,
        )
        origen = f"generación en memoria (seed={args.seed})"

    # Estructuras para controlar el orden de salida, el ID base y qué tareas faltan por responder
    orden_tareas = [t["task_id"] for t in tareas]
    mapa_base = {t["task_id"]: t.get("base_task_id", t["task_id"]) for t in tareas}
    pendientes = set(orden_tareas)

    # Conecta con RabbitMQ y declara las colas durables
    connection = create_connection(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
    )
    channel = connection.channel()
    declare_queues(channel)

    print(
        f"[Cliente] Conectado a RabbitMQ ({args.host}:{args.port}). "
        f"Publicando {len(tareas)} tarea(s) desde {origen} en '{TASK_QUEUE}'..."
    )

    # Inicia el cronómetro total justo antes de publicar la primera tarea
    inicio_total = time.perf_counter()

    # Publica cada tarea en la cola compartida con entrega persistente
    for tarea in tareas:
        mensaje = {
            "task_id": tarea["task_id"],
            "nota_aprobacion": tarea["nota_aprobacion"],
            "notas": tarea["notas"],
        }
        channel.basic_publish(
            exchange="",
            routing_key=TASK_QUEUE,
            body=json.dumps(mensaje, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
            ),
            mandatory=True,
        )
        print(
            f"[Cliente] -> Publicada tarea {tarea['task_id']} "
            f"({len(tarea['notas'])} notas)"
        )

    # Si se pidió solo publicar, cierra la conexión y termina sin esperar respuestas
    if args.publish_only:
        print(
            "\n[Cliente] Modo --publish-only finalizado. "
            f"Las tareas quedaron encoladas en '{TASK_QUEUE}'."
        )
        connection.close()
        return

    # Fase de recepción: consulta la cola de resultados hasta recibir todas las tareas o vencer el timeout
    print(f"\n[Cliente] Esperando resultados en '{RESULT_QUEUE}' (timeout={args.timeout}s)...")
    resultados: dict[str, dict[str, Any]] = {}
    duplicados = 0
    deadline = time.perf_counter() + args.timeout

    try:
        while pendientes and time.perf_counter() < deadline:
            # Consulta si hay un mensaje listo en la cola de resultados (sin auto_ack)
            method_frame, _header_frame, body = channel.basic_get(
                queue=RESULT_QUEUE, auto_ack=False
            )
            # Si la cola está vacía por ahora, espera 50 ms antes de volver a consultar
            if method_frame is None:
                time.sleep(0.05)
                continue

            # Decodifica el JSON de respuesta; si viene corrupto lo descarta con ACK
            try:
                data = json.loads(body.decode("utf-8"))
                task_id = str(data.get("task_id", ""))
            except json.JSONDecodeError:
                channel.basic_ack(delivery_tag=method_frame.delivery_tag)
                continue

            # Caso 1: corresponde a una tarea pendiente de esta ejecución -> se guarda y se confirma
            if task_id in pendientes:
                resultados[task_id] = data
                pendientes.remove(task_id)
                channel.basic_ack(delivery_tag=method_frame.delivery_tag)
                reent_str = " [REENTREGADA]" if data.get("redelivered") else ""
                print(
                    f"[Cliente] <- Resultado recibido para {task_id}{reent_str} "
                    f"desde {data.get('worker_id', 'desconocido')} "
                    f"({len(resultados)}/{len(orden_tareas)})"
                )
            # Caso 2: resultado duplicado (ya recibido antes) -> se ignora de forma idempotente y se cuenta
            elif task_id in resultados:
                duplicados += 1
                channel.basic_ack(delivery_tag=method_frame.delivery_tag)
                print(f"[Cliente] !! Resultado duplicado ignorado para {task_id}")
            # Caso 3: mensaje sobrante de otra ejecución anterior -> se confirma para limpiar la cola
            else:
                channel.basic_ack(delivery_tag=method_frame.delivery_tag)
    finally:
        # Detiene el cronómetro total y cierra la conexión con RabbitMQ
        tiempo_total = time.perf_counter() - inicio_total
        if connection.is_open:
            connection.close()

    # Muestra la tabla resumen en consola
    imprimir_resumen(orden_tareas, resultados, duplicados, tiempo_total)

    # Si se especificó --output, guarda toda la corrida en un archivo JSON de evidencia
    if args.output:
        resumen_json = {
            "origen": origen,
            "tiempo_total_s": round(tiempo_total, 4),
            "tareas_enviadas": len(orden_tareas),
            "tareas_completadas": sum(
                1 for r in resultados.values() if r.get("status") == "ok"
            ),
            "duplicados": duplicados,
            "participacion": dict(
                Counter(str(r.get("worker_id", "desconocido")) for r in resultados.values())
            ),
            "resultados": [
                {
                    "base_task_id": mapa_base[tid],
                    "task_id": tid,
                    **(resultados[tid] if tid in resultados else {"status": "timeout"}),
                }
                for tid in orden_tareas
            ],
        }
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(resumen_json, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        print(f"\n[Cliente] Evidencia guardada en: {out_path}")


if __name__ == "__main__":
    main()
