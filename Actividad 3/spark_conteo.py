from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder.appName("ConteoAlertas").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType())])

df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "kafka:19092")
      .option("subscribe", "alertas-criticas")
      .option("startingOffsets", "latest")
      .load())

datos = (df.selectExpr("CAST(value AS STRING) AS json")
           .select(from_json(col("json"), schema).alias("d"))
           .select("d.*"))

conteo = datos.groupBy("sensor_id").count()

query = (conteo.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", "false")
         .trigger(processingTime="5 seconds")
         .start())
query.awaitTermination()
