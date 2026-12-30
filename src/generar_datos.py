"""Generador reproducible de datos de prueba para el problema de Calificaciones."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import random
from typing import Any

from common import NOTA_APROBACION_DEFAULT, NOTA_MAXIMA, NOTA_MINIMA


def generar_lotes(
    num_tasks: int = 10,
    records_per_task: int = 100,
    nota_aprobacion: float = NOTA_APROBACION_DEFAULT,
    seed: int = 42,
) -> list[dict[str, Any]]:
    """Genera un conjunto determinista de tareas de calificaciones (1.0 a 7.0)."""
    # Usa una semilla fija (seed) para generar siempre exactamente las mismas notas
    rng = random.Random(seed)
    tareas: list[dict[str, Any]] = []
    for i in range(1, num_tasks + 1):
        # Genera una lista de notas aleatorias entre 1.0 y 7.0 con un decimal
        notas = [round(rng.uniform(NOTA_MINIMA, NOTA_MAXIMA), 1) for _ in range(records_per_task)]
        # Arma el diccionario de la tarea con su ID base (T001, T002, ...), umbral y notas
        tareas.append(
            {
                "task_id": f"T{i:03d}",
                "nota_aprobacion": nota_aprobacion,
                "notas": notas,
            }
        )
    return tareas


def main() -> None:
    # Define los argumentos que se pueden pasar por consola al script
    parser = argparse.ArgumentParser(
        description="Genera un archivo JSON con lotes de calificaciones para pruebas reproducibles."
    )
    parser.add_argument("--tasks", type=int, default=10, help="Cantidad de tareas (mínimo 10)")
    parser.add_argument(
        "--records", type=int, default=100, help="Cantidad de notas por tarea (mínimo 100)"
    )
    parser.add_argument(
        "--threshold", type=float, default=NOTA_APROBACION_DEFAULT, help="Nota mínima de aprobación"
    )
    parser.add_argument("--seed", type=int, default=42, help="Semilla aleatoria")
    parser.add_argument(
        "--output",
        default="data/tareas_prueba.json",
        help="Ruta de salida del archivo JSON generado",
    )
    args = parser.parse_args()

    # Genera la lista de tareas con los parámetros elegidos
    tareas = generar_lotes(
        num_tasks=args.tasks,
        records_per_task=args.records,
        nota_aprobacion=args.threshold,
        seed=args.seed,
    )

    # Crea la carpeta de salida si no existe y guarda el archivo JSON formateado
    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(tareas, indent=2, ensure_ascii=False), encoding="utf-8")
    print(
        f"Archivo generado: {out_path} "
        f"({len(tareas)} tareas, {args.records} notas por tarea, seed={args.seed})"
    )


if __name__ == "__main__":
    main()
