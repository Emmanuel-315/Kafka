from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, avg, round as sround
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder.appName("VentanaAlertas").getOrCreate()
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
           .select("d.*")
           .withColumn("ts", to_timestamp(col("timestamp"))))

resultado = (datos
             .withWatermark("ts", "30 seconds")
             .groupBy(window(col("ts"), "30 seconds", "10 seconds"), col("sensor_id"))
             .agg(sround(avg("temperatura"), 2).alias("temp_media")))

query = (resultado.writeStream
         .outputMode("update")
         .format("console")
         .option("truncate", "false")
         .start())
query.awaitTermination()
