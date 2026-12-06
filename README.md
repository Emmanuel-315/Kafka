# Proyecto Kafka: telemetría IoT con Kafka, MongoDB y Spark

Pipeline de ejemplo con sensores de un invernadero. Kafka y MongoDB corren en Docker
(`docker-compose.yaml`); los scripts de las Actividades 1 y 2 son Python y los de la
Actividad 3 son PySpark Structured Streaming.

## Puesta en marcha

```bash
docker compose up -d          # arranca kafka-broker-1 y mongodb
pip install -r requirements.txt
```

Guía completa paso a paso: [GUIA-docker-y-ejecucion.md](GUIA-docker-y-ejecucion.md)

## Scripts

| Actividad | Script | Qué hace |
|---|---|---|
| 1 | `Actividad1/productor_iot.py` | Cada 2 s envía `sensor_id` (S-01..S-04) y `temperatura` (15-38 °C) al topic `telemetria-iot`. |
| 1 | `Actividad1/consumidor_iot.py` | Lee el topic, añade `ubicacion`, `responsable` y `timestamp`, y guarda en MongoDB (`telemetria_enriquecida`). |
| 2 | `Actividad2/productor_sensor.py` | Cada segundo envía `sensor_id`, `temperatura` y `timestamp` a `telemetria-bruta`. |
| 2 | `Actividad2/filtro_alertas.py` | Consume `telemetria-bruta`; si `temperatura > 30` la publica en `alertas-criticas`, si no la descarta. |
| 2 | `Actividad2/consumidor_mongodb.py` | Lee solo `alertas-criticas` y guarda cada mensaje en MongoDB (`alertas_temperatura`). |
| 3 | `Actividad3/spark_conteo.py` | Spark Streaming: cuenta alertas por sensor, tabla en consola cada 5 s (`complete`). |
| 3 | `Actividad3/spark_ventana.py` | Spark Streaming: temperatura media por sensor en ventanas de 30 s cada 10 s, con watermark de 30 s (`update`). |

## Configuración

Los scripts leen dos variables de entorno opcionales:

- `KAFKA_BOOTSTRAP` (por defecto `localhost:9092`; desde otro contenedor, `kafka-broker-1:29092`)
- `MONGO_URI` (por defecto `mongodb://localhost:27017`)
