from kafka import KafkaProducer
import json, random, time

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'))

print("Productor IoT iniciado. Ctrl+C para detener.")
try:
    while True:
        mensaje = {
            "sensor_id": f"S-0{random.randint(1, 4)}",
            "temperatura": round(random.uniform(15, 38), 1)
        }
        producer.send('telemetria-iot', value=mensaje)
        print("Enviado:", mensaje)
        time.sleep(2)
except KeyboardInterrupt:
    producer.close()
