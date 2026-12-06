from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-iot',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')))

coleccion = MongoClient("mongodb://localhost:27017")["invernadero"]["telemetria_enriquecida"]

print("Consumidor IoT iniciado...")
for msg in consumer:
    d = msg.value
    doc = {
        "sensor_id": d["sensor_id"],
        "temperatura": d["temperatura"],
        **sensores_info[d["sensor_id"]],
        "timestamp": datetime.now().isoformat()
    }
    print("Guardando:", doc)
    coleccion.insert_one(doc)
