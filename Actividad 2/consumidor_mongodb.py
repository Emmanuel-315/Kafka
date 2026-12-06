from kafka import KafkaConsumer
from pymongo import MongoClient
import json

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-mongo',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')))

coleccion = MongoClient("mongodb://localhost:27017")["sensores"]["alertas_temperatura"]

print("Consumidor MongoDB iniciado...")
for msg in consumer:
    d = msg.value
    print("Guardando:", d)
    coleccion.insert_one(d)
