"""Compara los resultados JSON generados con 1 trabajador y 2 trabajadores."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys


def main() -> None:
    # Recibe por consola las rutas de los dos archivos JSON a comparar (1W y 2W)
    parser = argparse.ArgumentParser(
        description="Verifica que los resultados de 1 trabajador y 2 trabajadores coincidan exactamente."
    )
    parser.add_argument("archivo_1w", help="JSON de resultados con 1 trabajador")
    parser.add_argument("archivo_2w", help="JSON de resultados con 2 trabajadores")
    args = parser.parse_args()

    # Carga ambos archivos JSON en memoria
    d1 = json.loads(Path(args.archivo_1w).read_text(encoding="utf-8"))
    d2 = json.loads(Path(args.archivo_2w).read_text(encoding="utf-8"))

    # Extrae un diccionario {T001: resultado, T002: resultado, ...} usando base_task_id
    # (sin el sufijo único de corrida) para poder comparar tarea contra tarea
    r1 = {item["base_task_id"]: item.get("resultado") for item in d1["resultados"]}
    r2 = {item["base_task_id"]: item.get("resultado") for item in d2["resultados"]}

    # Verifica que ambos archivos tengan exactamente las mismas tareas
    if r1.keys() != r2.keys():
        print("ERROR: Los conjuntos de tareas no coinciden.")
        sys.exit(1)

    # Compara uno por uno los resultados calculados (cantidad, promedio, aprobados y %)
    diferencias = []
    for tid in sorted(r1.keys()):
        if r1[tid] != r2[tid]:
            diferencias.append((tid, r1[tid], r2[tid]))

    # Si existe alguna diferencia, la informa y termina con código de error
    if diferencias:
        print(f"ERROR: Se encontraron {len(diferencias)} diferencia(s):")
        for tid, v1, v2 in diferencias:
            print(f"  - {tid}: 1W={v1} vs 2W={v2}")
        sys.exit(1)

    # Si todo coincide, muestra confirmación, tiempos totales y reparto de participación
    print(f"OK: Las {len(r1)} tareas coinciden exactamente entre 1 trabajador y 2 trabajadores.")
    print(f"  - Tiempo 1 trabajador : {d1['tiempo_total_s']:.3f} s | Participación: {d1['participacion']}")
    print(f"  - Tiempo 2 trabajadores: {d2['tiempo_total_s']:.3f} s | Participación: {d2['participacion']}")


if __name__ == "__main__":
    main()
