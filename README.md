# Distributed Grade Processing with RabbitMQ

**Distributed Systems** project (December 2026) based on **Option 3: Grades**, aligned with the course lab setup (`rabbitmq:4-management`, durable queues, persistent messages, `prefetch_count=1`, and manual `basic_ack` acknowledgments).

## 1. Project Structure

```text
RabbitMQ/
├── .gitignore                             # Exclusions for virtual environments, caches, and LaTeX temp files
├── README.md                              # Setup, execution, and testing instructions
├── docker-compose.yml                     # Local orchestration for RabbitMQ 4, 2 workers, and client
├── docker/
│   ├── Dockerfile                         # Python 3.12 image for client and workers
│   └── requirements.txt                   # Dependency: pika==1.3.2
├── src/
│   ├── common.py                          # Connection settings, credentials, and queue declarations
│   ├── generar_datos.py                   # Deterministic test data generator (10 tasks x 100 grades)
│   ├── worker.py                          # Worker that consumes, validates, and processes grade batches
│   ├── client.py                          # Client that publishes tasks, gathers results, and saves evidence
│   └── verificar_resultados.py            # Compares outputs between 1-worker and 2-worker runs
├── data/
│   └── tareas_prueba.json                 # Reproducible test dataset (10 tasks of 100 grades from 1.0 to 7.0)
├── evidencias/
│   ├── resultado_1_trabajador.json        # 1-worker run evidence (delay=0.5s)
│   ├── resultado_2_trabajadores.json      # 2-worker run evidence (delay=0.5s)
│   ├── resultado_1w_sin_delay.json        # 1-worker run evidence (delay=0.0s)
│   ├── resultado_2w_sin_delay.json        # 2-worker run evidence (delay=0.0s)
│   ├── resultado_fallo.json               # Crash-and-restart fault-tolerance test evidence (delay=1.5s)
│   └── logs_prueba_fallo.txt              # Console log from the fault-tolerance test
├── docs/
│   ├── Enunciado_RabbitMQ_Sistemas_Distribuidos.md  # Project prompt and grading rubric
│   ├── beamer.pdf                         # Presentation slides for the live demo (Second deliverable)
│   ├── guion_presentacion.md              # Presentation script per team member
│   ├── respuestas_preguntas.md            # Q&A preparation for the project defense
│   ├── Material de Clases/                # Course guides and base lab code
│   └── entrega/
│       ├── RabbitMQ.pdf                   # Final submitted technical report (PDF)
│       └── RabbitMQ_Calificaciones_Entrega1.zip  # Compressed package for the first deliverable
└── Informes/
    ├── Trabajo.tex                        # LaTeX source for the technical report
    ├── Trabajo.pdf                        # Compiled technical report
    ├── Anexos.tex                         # Report appendices
    ├── bibliografia.bib                   # Bibliographic references
    └── images/                            # Figures and evidence screenshots
```

## 2. Prerequisites

- **With Docker (local testing / RabbitMQ server):** Docker Desktop installed and running.
- **On remote worker nodes (separate physical or virtual machines):** Python 3.10+ and `pip install -r docker/requirements.txt`.
- Open TCP ports on the machine hosting RabbitMQ:
  - `5672`: AMQP protocol (client and worker communication).
  - `15672`: Management web UI (`http://<SERVER_IP>:15672`, default credentials `alumno` / `laboratorio123`).

---

## 3. Running Local Tests (Docker Compose)

First, clone the repository and navigate into the project root directory:
```powershell
git clone https://github.com/feveja/RabbitMQ.git
cd RabbitMQ
```

All commands below are executed from the project root (`RabbitMQ/`).

### 3.1 Generate (or Regenerate) the Test Dataset
```powershell
docker compose run --rm --build --entrypoint python client generar_datos.py --tasks 10 --records 100 --seed 42 --output data/tareas_prueba.json
```

### 3.2 Test 1: Processing with 1 Worker
```powershell
docker compose up -d --build rabbitmq worker1
docker compose run --rm client --input data/tareas_prueba.json --output evidencias/resultado_1_trabajador.json
```

### 3.3 Test 2: Processing with 2 Workers and Result Equivalence Verification
```powershell
docker compose up -d --build worker2
docker compose run --rm client --input data/tareas_prueba.json --output evidencias/resultado_2_trabajadores.json
docker compose run --rm --entrypoint python client verificar_resultados.py evidencias/resultado_1_trabajador.json evidencias/resultado_2_trabajadores.json
```

### 3.4 Test 3: Stopping and Restarting a Worker Mid-Execution (Fault Tolerance)
1. Restart both workers with a longer simulated processing delay (`1.5s`) so the failure can be observed while tasks are in flight:
   ```powershell
   $env:PROCESSING_DELAY="1.5"
   docker compose up -d --force-recreate worker1 worker2
   ```
2. In one terminal, start the client:
   ```powershell
   docker compose run --rm client --input data/tareas_prueba.json --output evidencias/resultado_fallo.json
   ```
3. About 2 seconds after execution starts, abruptly kill `worker-2` from another terminal:
   ```powershell
   docker kill worker-2
   ```
4. Wait about 3 seconds (the task `worker-2` was processing will be redelivered with `[REENTREGADA]` to `worker-1`), then restart `worker-2`:
   ```powershell
   docker start worker-2
   ```
5. Observe that `worker-2` reconnects and resumes picking up pending tasks until all 10 tasks finish without any data loss.

### 3.5 Stop the Environment
```powershell
docker compose down
```
*(To also remove the persistent RabbitMQ volume: `docker compose down -v`.)*

---

## 4. Distributed Deployment Across Two Physical or Virtual Machines

Per the project specification, each worker must run on a separate physical or virtual machine, while the client and RabbitMQ may share one of them.

### Node A (RabbitMQ Server + Client + Worker 1)
1. Find the local IP address of Node A (e.g., `192.168.1.50`) using `ipconfig` (Windows) or `ip a` (Linux).
2. Allow inbound connections on TCP port `5672` in Node A's firewall (in Windows PowerShell as Administrator):
   ```powershell
   New-NetFirewallRule -DisplayName "RabbitMQ AMQP 5672" -Direction Inbound -Protocol TCP -LocalPort 5672 -Action Allow
   ```
3. Start RabbitMQ with Docker:
   ```powershell
   docker compose up -d rabbitmq
   ```
4. Start **Worker 1** on Node A:
   ```powershell
   pip install -r docker/requirements.txt
   python src/worker.py --host 127.0.0.1 --worker-id nodoA-trabajador-1 --delay 0.5
   ```

### Node B (Worker 2, Separate Physical Machine or VM)
1. Copy the `src/` folder and `docker/requirements.txt` to Node B and install `pika`:
   ```powershell
   pip install -r docker/requirements.txt
   ```
2. Start **Worker 2** pointing to Node A's IP address:
   ```powershell
   python src/worker.py --host 192.168.1.50 --worker-id nodoB-trabajador-2 --delay 0.5
   ```

### Running the Client (on Node A)
```powershell
python src/client.py --host 127.0.0.1 --input data/tareas_prueba.json --output evidencias/resultado_distribuido.json
```
The client's final summary will display both workers (`nodoA-trabajador-1` and `nodoB-trabajador-2`) processing tasks from the same shared queue.
