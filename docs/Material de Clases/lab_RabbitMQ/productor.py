"""Publica una tarea en RabbitMQ. Uso: python productor.py "Procesar pedido 12"""
import sys
import pika

COLA = "tareas_laboratorio"
CREDENCIALES = pika.PlainCredentials("alumno", "laboratorio123")
PARAMETROS = pika.ConnectionParameters(host="localhost", port=5672, credentials=CREDENCIALES)

mensaje = " ".join(sys.argv[1:]) or "Procesar solicitud 1"
conexion = pika.BlockingConnection(PARAMETROS)
try:
    canal = conexion.channel()
    canal.queue_declare(queue=COLA, durable=True)
    canal.basic_publish(
        exchange="",
        routing_key=COLA,
        body=mensaje.encode("utf-8"),
        properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
        mandatory=True,
    )
    print(f"Enviado: {mensaje}")
finally:
    conexion.close()
