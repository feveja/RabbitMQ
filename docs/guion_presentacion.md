## Distribución de Tareas y Resultados

### Lámina 10 y Lámina 11 (Equivalencia de Resultados y Reparto de Carga)

*(Señala la tabla y luego los bloques de la derecha).*

Ejecutamos las mismas 10 tareas de 100 notas primero con un trabajador y luego con dos. En la tabla se ven los promedios y aprobados de cada lote, y al comparar ambas corridas con `verificar_resultados.py` obtuvimos **100 % de coincidencia**, sin errores ni duplicados.

Con dos trabajadores la carga se repartió **5 y 5**, sin enviar copias repetidas. El orden no es alternado fijo porque cada trabajador toma la siguiente tarea apenas termina la anterior.

### Lámina 12 (Comparación de Tiempos y Sobrecarga de Mensajería)

*(Señala las barras azules y luego las grises).*

Con una carga simulada de medio segundo por tarea, el tiempo bajó de **5,035 a 2,530 segundos**, casi el doble de rápido (**1,99x**).

Sin esa pausa (`delay=0.0s`), calcular 100 notas toma menos de 1 milisegundo, así que el tiempo depende de la comunicación y de la espera de 50 ms del cliente al leer respuestas. Por eso el **5,33x** tiene asterisco: con un trabajador entró una pausa y con dos no. En resumen, sumar trabajadores acelera cuando el cálculo es pesado; si es muy liviano, pesa más la red. Ahora veremos qué ocurre ante fallos.
