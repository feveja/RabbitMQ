Sistemas Distribuidos

# Procesamiento distribuido de tareas con RabbitMQ

**Profesor:** Felipe Muñoz-Cañas.

**Fecha:** dic./2026

**Objetivo**

Implementar un servicio que distribuya tareas entre distintos nodos de una red mediante RabbitMQ. Pueden reutilizar y adaptar el código del taller realizado en clases.

**Descripción de la actividad**

Desarrollar una aplicación compuesta por un cliente, un servidor RabbitMQ y dos trabajadores:

• El cliente organiza el trabajo en tareas, las envía mediante RabbitMQ y reúne los resultados.

• Los trabajadores consumen tareas de una cola compartida, las procesan y devuelven sus resultados mediante RabbitMQ.

• Cada trabajador debe ejecutarse en una máquina física o virtual diferente. El cliente y RabbitMQ pueden compartir una de esas máquinas.

Ambos trabajadores deben poder resolver cualquier tarea del problema elegido. Las tareas deben repartirse entre ellos, sin enviar intencionalmente una copia a cada trabajador.

**Problemas disponibles**

Elijan una de las siguientes opciones. En todas ellas, cada tarea consiste en procesar un lote de datos independiente. Por ejemplo, en la opción de temperaturas, una tarea puede contener 100 lecturas sobre las que un trabajador calcula los resultados solicitados.

| **Opción** | **Datos por archivo** | **Resultado por tarea** |
|---|---|---|
| 1. Temperaturas | Lecturas de temperatura. | Cantidad de lecturas, promedio, mínimo y máximo. |
| 2. Ventas | Montos de ventas individuales. | Cantidad de ventas, monto total, promedio y venta de mayor valor. |
| 3. Calificaciones | Notas entre 1,0 y 7,0. | Cantidad de notas, promedio, cantidad y porcentaje de aprobados con nota igual o superior a 4,0. |
| 4. Tiempos de respuesta | Mediciones en milisegundos. | Cantidad de mediciones, promedio, máximo y cantidad que supera el umbral indicado por el cliente. |
| 5. Consumo eléctrico | Registros de consumo en kWh. | Cantidad de registros, consumo total, promedio y consumo máximo. |
| 6. Inventario | Stock disponible y stock mínimo de cada producto. | Cantidad de productos, total de unidades, cantidad de productos sin stock y cantidad bajo el stock mínimo. |
| 7. Control de peso | Pesos de productos en gramos. | Cantidad de productos, peso promedio, cantidad y porcentaje fuera del intervalo aceptable indicado por el cliente. |

El cliente debe preparar y enviar al menos 10 tareas, con un mínimo de 100 registros válidos cada una. Pueden generar los datos ficticios directamente en el programa, sin utilizar archivos. Cada mensaje debe incluir un identificador único de tarea, el lote de datos y los parámetros necesarios para procesarlo. Pueden utilizar JSON como formato de intercambio.

**Requisitos mínimos**

1\. Asignar un identificador único a cada tarea para relacionarla con su resultado.

2\. Mostrar qué trabajador procesó cada tarea y el resultado obtenido.

3\. Comprobar que ambos trabajadores participan. No se exige que reciban exactamente la misma cantidad de tareas.

4\. Mostrar en el cliente un resumen final con las tareas completadas, sus resultados y los errores informados.

5\. Documentar cómo configurar y ejecutar los componentes. Una interfaz de consola es suficiente.

**Pruebas requeridas**

• Procesar el mismo conjunto de tareas primero con un trabajador y luego con dos. Verificar que los resultados coincidan.

• Registrar el tiempo total en ambos casos, desde el envío de las tareas hasta la recepción de todos los resultados. No se exige que dos trabajadores sean más rápidos; deben explicar lo observado.

• Detener un trabajador durante una ejecución y observar qué ocurre con las tareas pendientes y con la tarea que estaba procesando. Reiniciarlo y documentar el comportamiento, incluyendo posibles pérdidas o repeticiones de tareas.

**Primera entrega**

Entreguen el código fuente, los datos de prueba o el código utilizado para generarlos, las instrucciones de ejecución y un informe técnico de entre 3 y 5 páginas, sin contar portada ni anexos. El informe debe incluir los apartados indicados a continuación. Las capturas y los registros extensos pueden incorporarse como anexos; los resultados principales y su análisis deben quedar en el cuerpo del informe.

• Diagrama de arquitectura con componentes, nodos y comunicación.

• Descripción de las tareas y del formato de los mensajes.

• Evidencias de participación de ambos trabajadores.

• Resultados de las pruebas, comportamiento ante fallos y limitaciones.

**Segunda entrega**

Presenten y demuestren el funcionamiento del servicio. Expliquen las decisiones de implementación, muestren la distribución de tareas y los resultados, y comenten el comportamiento ante fallos. Si realizaron cambios desde la primera entrega, adjunten el código y la documentación actualizados.

**Fechas de entrega**

| **Entrega** | **Contenido** | **Fecha** |
|---|---|---|
| Primera entrega | Informe técnico, código, datos de prueba e instrucciones. | 23 / dic. / 2026 |
| Segunda entrega | Presentación y demostración del servicio. | 30 / dic. / 2026 |
