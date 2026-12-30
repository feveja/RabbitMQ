# Respuestas a Preguntas de Defensa (RabbitMQ)

**Profesor:** Felipe Muñoz-Cañas  
**Proyecto:** Procesamiento distribuido de tareas con RabbitMQ (Opción 3: Calificaciones)

---

## 1. Explica cómo viaja una tarea desde el cliente hasta que recibe su resultado

1. **Preparación en el cliente (`src/client.py`):** carga el lote de 100 notas desde `data/tareas_prueba.json` (o lo genera en memoria), le asigna un `task_id` único por corrida (ej. `T001-e6d72c`) y lo guarda en el conjunto `pendientes`.
2. **Publicación en la cola de tareas:** el cliente serializa la tarea a JSON UTF-8 y la publica mediante `channel.basic_publish` en `cola_calificaciones_tareas` (cola durable, mensaje persistente y `mandatory=True`).
3. **Entrega desde RabbitMQ a un trabajador:** ambos trabajadores escuchan `cola_calificaciones_tareas` con `prefetch_count=1` y `auto_ack=False`. RabbitMQ entrega la tarea a un único trabajador que esté libre (sin duplicarla).
4. **Validación y procesamiento (`src/worker.py`):** el trabajador recibe el mensaje en `on_message`, decodifica el JSON, valida que las notas sean numéricas en `[1.0, 7.0]` y calcula cantidad, promedio, aprobados ($\ge 4.0$) y porcentaje (o captura el error con `status="error"`).
5. **Publicación del resultado y ACK manual:** el trabajador construye el JSON de respuesta (con `task_id`, `worker_id`, `redelivered`, `status` y `resultado`), lo publica en `cola_calificaciones_resultados` y recién entonces envía `ch.basic_ack` para confirmar que la tarea fue completada.
6. **Recepción en el cliente (`src/client.py`):** el cliente consulta `cola_calificaciones_resultados` con `channel.basic_get`, asocia el resultado por `task_id`, lo saca de `pendientes`, envía `basic_ack` y al completar todas las tareas imprime el resumen final.

---

## 2. Si un trabajador procesa las tareas más rápido que el otro, ¿qué comportamiento esperarías observar?

El trabajador más rápido **terminará procesando una mayor proporción de tareas** que el más lento, de forma automática.

Esto ocurre porque configuramos **despacho justo (*fair dispatch*)** con `channel.basic_qos(prefetch_count=1)` y `auto_ack=False` (`src/worker.py`, líneas 102 y 205). RabbitMQ no reparte las tareas en ronda fija (*round-robin* ciego), sino que solo entrega una tarea nueva a un trabajador cuando este confirma (`basic_ack`) la anterior. Así, el trabajador más rápido se desocupa antes, pide más trabajo y evita que se forme un cuello de botella esperando al trabajador lento.

---

## 3. ¿Qué función cumple la cola de resultados?

La cola `cola_calificaciones_resultados` cumple cuatro funciones clave:

1. **Desacoplar la respuesta:** permite que los trabajadores devuelvan sus resultados sin necesitar conocer la IP ni mantener una conexión directa con el cliente.
2. **Almacenamiento temporal seguro (durabilidad):** como es una cola durable (`durable=True`) con mensajes persistentes, las respuestas no se pierden si llegan más rápido de lo que el cliente las lee.
3. **Recolección asíncrona y ordenada:** permite que varios trabajadores publiquen resultados en paralelo sin interferirse, mientras el cliente los recoge uno a uno y los correlaciona mediante `task_id`.
4. **Reporte de errores:** también transporta mensajes con `status="error"` cuando una tarea tiene datos inválidos, para que el cliente los muestre en el resumen final.

---

## 4. ¿Qué problema podría producirse si una tarea se procesa dos veces? ¿Cómo lo resolverías?

**Cuándo puede ocurrir:** con entrega *at-least-once* (`auto_ack=False`), si un trabajador cae justo **después** de publicar el resultado en `cola_calificaciones_resultados`, pero **antes** de enviar `basic_ack` de la tarea original, RabbitMQ reencolará la tarea y otro trabajador la procesará por segunda vez.

**Qué problemas podría causar:**
- **Trabajo redundante:** consumo innecesario de CPU/tiempo.
- **Resultados duplicados o inconsistentes:** si el cliente no controla duplicados, podría contar la misma tarea dos veces, corromper estadísticas globales o dar por terminado el lote antes de recibir otras tareas distintas. *(En sistemas con efectos secundarios, como cobros o descuentos de stock, esto sería crítico).*

**Cómo lo resolvemos en nuestro sistema (idempotencia):**
1. **Identificador único por tarea y corrida (`task_id`):** cada tarea lleva un ID único (ej. `T001-e6d72c`).
2. **Deduplicación idempotente en el cliente (`src/client.py`, líneas 319-333):** el cliente mantiene un conjunto `pendientes` y un diccionario `resultados`. Si llega un resultado cuyo `task_id` ya está en `resultados`, lo **ignora** (no lo sobreescribe ni lo vuelve a contabilizar como tarea nueva), suma 1 al contador `duplicados` y hace `basic_ack` para sacarlo de la cola.

---

## 5. Localiza y muestra en el código dónde se establece la conexión con RabbitMQ

La función centralizada de conexión está en **`src/common.py`, líneas 25 a 63**:

```python
# src/common.py (líneas 25-58)
def create_connection(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    user: str = DEFAULT_USER,
    password: str = DEFAULT_PASS,
    retries: int = 12,
    retry_delay: float = 2.0,
) -> pika.BlockingConnection:
    credentials = pika.PlainCredentials(user, password)
    params = pika.ConnectionParameters(
        host=host,
        port=port,
        credentials=credentials,
        heartbeat=30,
        blocked_connection_timeout=30,
    )

    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError as exc:
            last_error = exc
            time.sleep(retry_delay)
```

Esta función es invocada desde ambos componentes:
- **En el cliente (`src/client.py`, líneas 244-251):**
  ```python
  connection = create_connection(
      host=args.host,
      port=args.port,
      user=args.user,
      password=args.password,
  )
  channel = connection.channel()
  declare_queues(channel)
  ```
- **En el trabajador (`src/worker.py`, líneas 92-99):**
  ```python
  connection = create_connection(
      host=args.host,
      port=args.port,
      user=args.user,
      password=args.password,
  )
  channel = connection.channel()
  declare_queues(channel)
  ```

---

## 6. ¿Cómo sabe el cliente que terminó de procesar todas las tareas?

Antes de publicar, el cliente guarda todos los `task_id` enviados en un conjunto llamado **`pendientes`** (`src/client.py`, líneas 239-241):

```python
orden_tareas = [t["task_id"] for t in tareas]
pendientes = set(orden_tareas)
```

Luego entra en un bucle (`src/client.py`, línea 299) que sigue ejecutándose **mientras queden elementos en `pendientes` y no venza el `timeout`** (`deadline`):

```python
while pendientes and time.perf_counter() < deadline:
    ...
    if task_id in pendientes:
        resultados[task_id] = data
        pendientes.remove(task_id)
        channel.basic_ack(delivery_tag=method_frame.delivery_tag)
```

- Cada vez que llega una respuesta válida (sea `ok` o `error`) de una tarea pendiente, se elimina su `task_id` del conjunto `pendientes`.
- Cuando **`pendientes` queda vacío**, el bucle termina automáticamente: el cliente sabe que recibió las 10 respuestas esperadas (sin dejarse engañar por duplicados ni mensajes sobrantes de corridas anteriores).
- Si se cumple el `timeout` antes de vaciar `pendientes`, el bucle se detiene y marca las tareas faltantes como `TIMEOUT` en el resumen final.

---

## 7. En el informe indican que dos trabajadores redujeron el tiempo de ejecución de 5,035 s a 2,530 s. ¿Significa que siempre obtendrán esa mejora?

**No.** Esa mejora cercana al doble (`1,99x`) solo ocurre cuando el **tiempo de procesamiento (cómputo) es mucho mayor que la sobrecarga de comunicación**.

En cambio, no siempre se obtendrá esa mejora por varios factores:
1. **Tareas muy livianas vs. sobrecarga de red/broker:** en nuestra prueba sin pausa (`delay=0.0s`), calcular 100 notas en Python toma menos de `1 ms`. En una red física real con latencia TCP/Wi-Fi, serializar JSON, enviarlo por AMQP y esperar la respuesta puede tardar más que el cálculo mismo; sumar trabajadores incluso puede no acelerar o empeorar el tiempo.
2. **Cuello de botella compartido (Ley de Amdahl):** la publicación inicial en el cliente, el broker único de RabbitMQ y la recolección de respuestas son partes secuenciales que no se aceleran al agregar trabajadores.
3. **Desbalance de tareas o nodos lentos:** si una sola tarea tarda mucho más que las demás (o un trabajador es mucho más lento), el tiempo total queda limitado por la última tarea en terminar.
4. **Fallas durante la ejecución:** si un trabajador se cae a mitad de la corrida, el tiempo total aumenta por la reentrega y el periodo con menos nodos activos (como se vio en la prueba de fallo: `10,523 s`).

---

## 8. Localiza en el código dónde se generan o asignan los identificadores de tarea y dónde se utilizan al recibir los resultados

### A. Dónde se generan o asignan los identificadores (`task_id`)

1. **ID base en el generador de datos (`src/generar_datos.py`, líneas 28-33):**
   ```python
   tareas.append(
       {
           "task_id": f"T{i:03d}",
           "nota_aprobacion": nota_aprobacion,
           "notas": notas,
       }
   )
   ```
2. **ID único por corrida en el cliente (`src/client.py`):**
   - **Generación en memoria (`src/client.py`, líneas 39-44):**
     ```python
     run_id = uuid.uuid4().hex[:6]
     ...
     task_id = f"T{i:03d}-{run_id}"
     ```
   - **Carga desde archivo JSON (`src/client.py`, líneas 64-70):**
     ```python
     run_id = uuid.uuid4().hex[:6]
     for idx, item in enumerate(raw, start=1):
         base_id = str(item.get("task_id", f"T{idx:03d}"))
         tareas.append(
             {
                 "task_id": f"{base_id}-{run_id}",
                 "base_task_id": base_id,
     ```
3. **Envío en el mensaje y eco en el trabajador:**
   - El cliente incluye `"task_id": tarea["task_id"]` al publicar (`src/client.py`, líneas 262-266).
   - El trabajador lee `task_id = str(payload.get("task_id", "desconocido"))` (`src/worker.py`, línea 128) y lo devuelve en `"task_id": task_id` dentro de la respuesta (`src/worker.py`, líneas 148 y 171).

### B. Dónde se utilizan al recibir los resultados

1. **Correlación, control de término y deduplicación (`src/client.py`, líneas 310-337):**
   ```python
   data = json.loads(body.decode("utf-8"))
   task_id = str(data.get("task_id", ""))
   ...
   if task_id in pendientes:
       resultados[task_id] = data
       pendientes.remove(task_id)
       channel.basic_ack(delivery_tag=method_frame.delivery_tag)
   elif task_id in resultados:
       duplicados += 1
       channel.basic_ack(delivery_tag=method_frame.delivery_tag)
   else:
       channel.basic_ack(delivery_tag=method_frame.delivery_tag)
   ```
2. **Presentación en la tabla final (`src/client.py`, líneas 102-136):** se recorre `orden_tareas` buscando `resultados.get(task_id)` para mostrar cada tarea en orden con su trabajador, métricas o error.
3. **Verificación 1W vs. 2W (`src/verificar_resultados.py`, líneas 24-25):** usa `base_task_id` (ej. `T001`) para emparejar y comparar los resultados entre distintas ejecuciones.
