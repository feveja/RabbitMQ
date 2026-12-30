# Laboratorio de Sistemas Distribuidos (90 minutos)

## Comunicación asíncrona con RabbitMQ, Python y Docker

**RA2** Comunicación por mensajes (colas, mensajes transitorios y persistentes) y desarrollo de un mecanismo de comunicación entre procesos remotos.

**Objetivo de aprendizaje:** implementar y analizar la comunicación asíncrona entre un productor y un consumidor mediante una cola administrada por RabbitMQ.

**Requisitos previos (listos antes de comenzar):** Docker Desktop o Docker Engine + Docker Compose, Python 3.10 o superior, conexión a internet solo para obtener la imagen y la biblioteca la primera vez. Tener disponibles los puertos locales 5672 y 15672.

**Importante:** toda la actividad se ejecuta inicialmente en un único equipo. Se utilizan procesos diferentes y un broker en contenedor, pero **esto no prueba distribución entre distintos computadores**. No abrir estos puertos hacia internet. Las credenciales son únicamente para este laboratorio local.

## Pasos

| Paso | Actividad                                                                                                     |
| ---- | ------------------------------------------------------------------------------------------------------------- |
| 1.   | Identificar productor, broker, cola, consumidor y comunicación asíncrona.                                     |
| 2.   | Levantar RabbitMQ en Docker y explorar la interfaz de administración.                                         |
| 3.   | Ejecutar `productor.py` y `consumidor.py`; analizar el recorrido de un mensaje.                               |
| 4.   | Detener consumidor, publicar varios mensajes, inspeccionar la cola y reanudar.                                |
| 5.   | Reiniciar RabbitMQ y verificar qué sucede con mensajes pendientes; contrastar persistencia y acknowledgments. |
| 6.   | Responder preguntas breves y compartir conclusiones.                                                          |

## 1. Iniciar RabbitMQ

En la carpeta donde se encuentra `compose.yaml`:

```bash
docker compose up -d
docker compose ps
```

Esperar a que termine de iniciar (puede tardar un poco). Ingresar a http://localhost:15672 con **alumno / laboratorio123**. Abrir la sección **Queues and Streams**. Si no carga todavía, revisar `docker compose logs rabbitmq` y volver a intentarlo.

La interfaz utiliza el puerto **15672**. Las aplicaciones Python se conectan por **5672**.

## 2. Preparar Python

```bash
python -m venv .venv
```

Activar el entorno virtual:

- **Windows (PowerShell):** `.venv\\Scripts\\Activate.ps1`
- **macOS/Linux:** `source .venv/bin/activate`

Si la política de PowerShell impide activar el entorno, usar directamente `.venv\\Scripts\\python.exe` en lugar de `python` para los comandos posteriores.

```bash
python -m pip install -r requirements.txt
```

## 3. Producir y consumir un mensaje

En la **terminal A**:

```bash
python consumidor.py
```

En la **terminal B**:

```bash
python productor.py "Procesar pedido 101"
```

Verificar el mensaje que imprime cada aplicación y revisar la cola `tareas_laboratorio` en la interfaz web.

**Responder:** ¿con cuál proceso se comunica directamente el productor: con el consumidor o con RabbitMQ? ¿Qué ventaja representa esta intermediación?

## 4. Experimentar con comunicación asíncrona

1. Detener el consumidor con **Ctrl+C**.
2. Ejecutar el productor tres veces con mensajes distintos.
3. Revisar en la interfaz cuántos mensajes están **Ready**.
4. Iniciar nuevamente el consumidor y observar cómo procesa los mensajes.
5. Comprobar que la cola se vacía después de recibir y confirmar los mensajes.

**Responder:** ¿qué ocurre cuando el consumidor no está conectado? ¿Por qué esto es distinto de una interacción cliente-servidor síncrona típica?

## 5. Explorar persistencia (demostración guiada)

1. Detener el consumidor.
2. Publicar dos mensajes nuevos.
3. Confirmar que ambos aparecen como **Ready**.
4. Ejecutar `docker compose restart rabbitmq` (esperar a que el broker vuelva a estar disponible).
5. Revisar de nuevo la cola y arrancar el consumidor.

Los scripts declaran la cola como **durable** y publican mensajes marcados **persistent**. Esto favorece que los mensajes sobrevivan a reinicios del broker; no es una garantía absoluta en cualquier condición de fallo. El consumidor utiliza **confirmaciones manuales** (`basic_ack`) para indicar que completó cada tarea.

**Responder:** ¿cuál es la diferencia entre que una cola sea durable, que un mensaje sea persistent y que el consumidor confirme su procesamiento?

## 6. Preguntas de cierre (10 minutos)

1. Identifica productor, consumidor, broker y cola en el ejemplo.
2. ¿Qué sucede si se detiene el consumidor mientras siguen llegando mensajes?
3. ¿Qué aporta RabbitMQ frente a programar directamente un intercambio con sockets?
4. ¿El laboratorio demuestra comunicación entre máquinas distintas? Justifica.

**Evidencia sugerida:** capturas de la cola con mensajes pendientes, salida de productor/consumidor y respuestas breves a las preguntas. Actividad formativa, sin necesidad de crear una evaluación sumativa nueva.

## Finalizar

```bash
docker compose down
```

Este comando elimina el contenedor, **pero conserva el volumen con datos**. Para reiniciar el laboratorio desde cero, el docente puede usar `docker compose down -v` (borra los datos de RabbitMQ).

**Fuentes de apoyo:** https://www.rabbitmq.com/tutorials/tutorial-one-python y https://www.rabbitmq.com/tutorials/tutorial-two-python
