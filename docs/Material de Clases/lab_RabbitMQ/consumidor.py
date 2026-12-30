"""Consume tareas. Ejecutar en otra terminal: python consumidor.py"""
import time
import pika

COLA = "tareas_laboratorio"
CREDENCIALES = pika.PlainCredentials("alumno", "laboratorio123")
PARAMETROS = pika.ConnectionParameters(host="localhost", port=5672, credentials=CREDENCIALES)

conexion = pika.BlockingConnection(PARAMETROS)
canal = conexion.channel()
canal.queue_declare(queue=COLA, durable=True)
canal.basic_qos(prefetch_count=1)


def procesar(ch, metodo, propiedades, cuerpo):
    mensaje = cuerpo.decode("utf-8")
    print(f"Recibido: {mensaje}")
    time.sleep(1)  # Simula trabajo
    print(f"Procesado: {mensaje}")
    ch.basic_ack(delivery_tag=metodo.delivery_tag)


canal.basic_consume(queue=COLA, on_message_callback=procesar, auto_ack=False)
print("Esperando tareas... Ctrl+C para detener")
try:
    canal.start_consuming()
except KeyboardInterrupt:
    print("Consumidor detenido")
    canal.stop_consuming()
finally:
    conexion.close()
