# Procesamiento Distribuido de Calificaciones con RabbitMQ

Proyecto de **Sistemas Distribuidos** (diciembre de 2026) basado en la **Opción 3: Calificaciones** y alineado con el laboratorio de clases (`rabbitmq:4-management`, colas durables, mensajes persistentes, `prefetch_count=1` y confirmación manual `basic_ack`).

## 1. Estructura del proyecto

```text
RabbitMQ/
├── .gitignore                             # Exclusiones de entorno virtual, cachés y temporales LaTeX
├── README.md                              # Instrucciones de configuración, ejecución y pruebas
├── docker-compose.yml                     # Orquestación local de RabbitMQ 4, 2 trabajadores y cliente
├── docker/
│   ├── Dockerfile                         # Imagen Python 3.12 para cliente y trabajadores
│   └── requirements.txt                   # Dependencia: pika==1.3.2
├── src/
│   ├── common.py                          # Configuración de conexión, credenciales y declaración de colas
│   ├── generar_datos.py                   # Generador determinista de datos de prueba (10 tareas x 100 notas)
│   ├── worker.py                          # Trabajador que consume, valida y procesa lotes de calificaciones
│   ├── client.py                          # Cliente que publica tareas, reúne resultados y guarda evidencias
│   └── verificar_resultados.py            # Compara resultados entre 1 trabajador y 2 trabajadores
├── data/
│   └── tareas_prueba.json                 # Conjunto de prueba reproducible (10 tareas de 100 notas entre 1.0 y 7.0)
├── evidencias/
│   ├── resultado_1_trabajador.json        # Evidencia 1 trabajador (delay=0.5s)
│   ├── resultado_2_trabajadores.json      # Evidencia 2 trabajadores (delay=0.5s)
│   ├── resultado_1w_sin_delay.json        # Evidencia 1 trabajador (delay=0.0s)
│   ├── resultado_2w_sin_delay.json        # Evidencia 2 trabajadores (delay=0.0s)
│   ├── resultado_fallo.json               # Evidencia prueba de caída y reinicio (delay=1.5s)
│   └── logs_prueba_fallo.txt              # Registro de consola de la prueba de fallo
├── docs/
│   ├── Enunciado_RabbitMQ_Sistemas_Distribuidos.md  # Enunciado y rúbrica del proyecto
│   ├── beamer.pdf                         # Presentación para la demostración (Segunda entrega)
│   ├── guion_presentacion.md              # Guion de exposición por integrante
│   ├── respuestas_preguntas.md            # Banco de preguntas y respuestas para la defensa
│   ├── Material de Clases/                # Guías y código base del laboratorio
│   └── entrega/
│       ├── RabbitMQ.pdf                   # Informe final entregado en PDF
│       └── RabbitMQ_Calificaciones_Entrega1.zip  # Paquete comprimido de la primera entrega
└── Informes/
    ├── Trabajo.tex                        # Fuente LaTeX del informe técnico
    ├── Trabajo.pdf                        # Informe técnico compilado
    ├── Anexos.tex                         # Anexos del informe
    ├── bibliografia.bib                   # Referencias bibliográficas
    └── images/                            # Figuras y capturas de evidencias
```

## 2. Requisitos previos

- **Con Docker (pruebas locales / servidor RabbitMQ):** Docker Desktop instalado y en ejecución.
- **En nodos trabajadores remotos (máquinas físicas o virtuales distintas):** Python 3.10+ y `pip install -r docker/requirements.txt`.
- Puertos TCP abiertos en la máquina que aloja RabbitMQ:
  - `5672`: protocolo AMQP (comunicación de cliente y trabajadores).
  - `15672`: interfaz web de administración (`http://<IP_SERVIDOR>:15672`, credenciales por defecto `alumno` / `laboratorio123`).

---

## 3. Ejecución local de pruebas (Docker Compose)

Primero clona el repositorio y entra en la carpeta raíz del proyecto:
```powershell
git clone https://github.com/feveja/RabbitMQ.git
cd RabbitMQ
```

Todos los comandos siguientes se ejecutan desde la raíz del proyecto (`RabbitMQ/`).

### 3.1 Generar (o regenerar) los datos de prueba
```powershell
docker compose run --rm --build --entrypoint python client generar_datos.py --tasks 10 --records 100 --seed 42 --output data/tareas_prueba.json
```

### 3.2 Prueba 1: Procesamiento con 1 trabajador
```powershell
docker compose up -d --build rabbitmq worker1
docker compose run --rm client --input data/tareas_prueba.json --output evidencias/resultado_1_trabajador.json
```

### 3.3 Prueba 2: Procesamiento con 2 trabajadores y verificación de equivalencia
```powershell
docker compose up -d --build worker2
docker compose run --rm client --input data/tareas_prueba.json --output evidencias/resultado_2_trabajadores.json
docker compose run --rm --entrypoint python client verificar_resultados.py evidencias/resultado_1_trabajador.json evidencias/resultado_2_trabajadores.json
```

### 3.4 Prueba 3: Detener y reiniciar un trabajador durante la ejecución (tolerancia a fallos)
1. Reiniciar ambos trabajadores con un tiempo de procesamiento mayor (`1.5s`) para observar el fallo en curso:
   ```powershell
   $env:PROCESSING_DELAY="1.5"
   docker compose up -d --force-recreate worker1 worker2
   ```
2. En una terminal, iniciar el cliente:
   ```powershell
   docker compose run --rm client --input data/tareas_prueba.json --output evidencias/resultado_fallo.json
   ```
3. A los ~2 segundos de iniciada la ejecución, detener abruptamente `worker-2` desde otra terminal:
   ```powershell
   docker kill worker-2
   ```
4. Esperar ~3 segundos (se observará que la tarea que estaba procesando `worker-2` es reentregada con `[REENTREGADA]` a `worker-1`) y luego reiniciar `worker-2`:
   ```powershell
   docker start worker-2
   ```
5. Observar que `worker-2` se reconecta y continúa tomando tareas pendientes hasta completar las 10 tareas sin pérdidas.

### 3.5 Detener el entorno
```powershell
docker compose down
```
*(Para borrar también el volumen persistente de RabbitMQ: `docker compose down -v`).*

---

## 4. Despliegue distribuido en dos máquinas físicas o virtuales

Según el enunciado, cada trabajador debe ejecutarse en una máquina física o virtual diferente, mientras que el cliente y RabbitMQ pueden compartir una de ellas.

### Nodo A (Servidor RabbitMQ + Cliente + Trabajador 1)
1. Obtener la IP local del Nodo A (ej. `192.168.1.50`) con `ipconfig` (Windows) o `ip a` (Linux).
2. Permitir conexiones entrantes al puerto TCP `5672` en el firewall del Nodo A (en Windows PowerShell como administrador):
   ```powershell
   New-NetFirewallRule -DisplayName "RabbitMQ AMQP 5672" -Direction Inbound -Protocol TCP -LocalPort 5672 -Action Allow
   ```
3. Levantar RabbitMQ en Docker:
   ```powershell
   docker compose up -d rabbitmq
   ```
4. Ejecutar el **Trabajador 1** en el Nodo A:
   ```powershell
   pip install -r docker/requirements.txt
   python src/worker.py --host 127.0.0.1 --worker-id nodoA-trabajador-1 --delay 0.5
   ```

### Nodo B (Trabajador 2, máquina física o VM distinta)
1. Copiar la carpeta `src/` y `docker/requirements.txt` al Nodo B e instalar `pika`:
   ```powershell
   pip install -r docker/requirements.txt
   ```
2. Ejecutar el **Trabajador 2** apuntando a la IP del Nodo A:
   ```powershell
   python src/worker.py --host 192.168.1.50 --worker-id nodoB-trabajador-2 --delay 0.5
   ```

### Ejecución desde el Cliente (en Nodo A)
```powershell
python src/client.py --host 127.0.0.1 --input data/tareas_prueba.json --output evidencias/resultado_distribuido.json
```
En el resumen final del cliente aparecerán ambos trabajadores (`nodoA-trabajador-1` y `nodoB-trabajador-2`) procesando tareas de la misma cola compartida.
