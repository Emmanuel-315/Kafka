# Guía: Docker y ejecución del proyecto Kafka (Windows 11 + Docker Desktop)

## 1. Qué corre dónde

```
 WINDOWS (tu PowerShell / VS Code)
 ├─ scripts Python de las Actividades 1 y 2
 │      └─ se conectan a  localhost:9092 (Kafka)  y  localhost:27017 (MongoDB)
 │
 DOCKER DESKTOP
 ├─ contenedor kafka-broker-1   (puertos publicados: 9092)
 ├─ contenedor mongodb          (puerto publicado: 27017)
 └─ contenedor de Spark/Jupyter (affectionate_ganguly)
        └─ se conecta a  kafka-broker-1:29092  (por la red kafka_net)
```

| Quién se conecta | Dirección de Kafka |
|---|---|
| Scripts Python en Windows | `localhost:9092` |
| Comandos `kafka-*` dentro de `kafka-broker-1` | `kafka-broker-1:9092` |
| Spark en otro contenedor | `kafka-broker-1:29092` |

Dentro de un contenedor, `localhost` es **el propio contenedor**, no Windows ni otro contenedor.
Por eso Spark no puede usar `localhost:9092`.

## 2. Arrancar

1. Abre Docker Desktop y espera a que diga "Engine running".
2. Copia esta carpeta a `C:\Users\Francisco\spark-local\kafka-proyecto` (así también la ve el contenedor de Spark).
3. En PowerShell:

```powershell
cd C:\Users\Francisco\spark-local\kafka-proyecto
docker compose up -d
docker ps
```

Deben aparecer `kafka-broker-1` y `mongodb`. Si `docker compose` no existe, usa `docker-compose up -d`.
Espera unos 30 s y comprueba: `docker logs kafka-broker-1 --tail 5`.

## 3. Crear los topics (una sola vez)

```powershell
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic telemetria-iot
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic telemetria-bruta
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --create --if-not-exists --topic alertas-criticas
docker exec kafka-broker-1 kafka-topics --bootstrap-server kafka-broker-1:9092 --list
```

## 4. Instalar dependencias de Python (Windows)

```powershell
pip install -r requirements.txt
```

## 5. Actividad 1

Dos ventanas de PowerShell en la carpeta del proyecto:

```powershell
python Actividad1\productor_iot.py
python Actividad1\consumidor_iot.py
```

Comprobar MongoDB (para la captura, deja correr al menos 20 s para tener 10 documentos):

```powershell
docker exec -it mongodb mongosh
```
```javascript
use invernadero
db.telemetria_enriquecida.countDocuments()
db.telemetria_enriquecida.find({}, {_id: 0}).limit(10)
```

También puedes usar MongoDB Compass con `mongodb://localhost:27017`.

## 6. Actividad 2

Tres ventanas de PowerShell:

```powershell
python Actividad2\productor_sensor.py
python Actividad2\filtro_alertas.py
python Actividad2\consumidor_mongodb.py
```

Comprobación (entra con `docker exec -it mongodb mongosh`):

```javascript
use invernadero
db.alertas_temperatura.countDocuments()                          // mayor que 0
db.alertas_temperatura.countDocuments({temperatura: {$lte: 30}}) // debe dar 0
db.alertas_temperatura.find({}, {_id: 0}).limit(10)
```

## 7. Actividad 3 (necesita el pipeline de la Actividad 2 funcionando)

1. Conecta el contenedor de Spark a la red de Kafka (una sola vez; el contenedor debe estar corriendo):

```powershell
docker network connect kafka_net affectionate_ganguly
```

2. En una ventana nueva, lanza el Script A:

```powershell
docker exec -it -e KAFKA_BOOTSTRAP=kafka-broker-1:29092 affectionate_ganguly /usr/local/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 /home/jovyan/work/projects/kafka-proyecto/Actividad3/spark_conteo.py
```

3. En otra ventana, el Script B:

```powershell
docker exec -it -e KAFKA_BOOTSTRAP=kafka-broker-1:29092 affectionate_ganguly /usr/local/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 /home/jovyan/work/projects/kafka-proyecto/Actividad3/spark_ventana.py
```

La primera vez descarga el conector de Kafka (1 a 2 minutos). Después verás en la consola
la tabla `Batch: N`: cada 5 s en el Script A y cada 10 s en el B. Esa es la captura que se entrega.

## 8. Parar

`Ctrl+C` en cada ventana y luego:

```powershell
docker compose down        # conserva los datos
docker compose down -v     # borra también topics y MongoDB
```

## 9. Problemas frecuentes

| Síntoma | Causa y solución |
|---|---|
| `NoBrokersAvailable` | Kafka aún no arrancó o el compose no está levantado: `docker ps` y `docker logs kafka-broker-1`. |
| `ServerSelectionTimeoutError` (Mongo) | El contenedor `mongodb` no está corriendo: `docker compose up -d`. |
| Spark: `Connection refused` / timeout | Falta `docker network connect kafka_net ...` o usaste `localhost:9092` en vez de `kafka-broker-1:29092`. |
| Spark: `Failed to find data source: kafka` | Falta `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`. |
| `port is already allocated` (9092) | Otro contenedor usa el puerto: `docker ps` y detén el otro. |
| El consumidor no recibe mensajes viejos | Su grupo ya los leyó. Usa otro `group_id` o `docker compose down -v`. |
