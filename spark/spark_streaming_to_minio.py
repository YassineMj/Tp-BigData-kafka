from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("KafkaToMinIO") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minio") \
    .config("spark.hadoop.fs.s3a.secret.key", "minio123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("INFO")




spark.sparkContext.setLogLevel("INFO")  

schema = StructType([
    StructField("id_transaction", StringType()),
    StructField("type_transaction", StringType()),
    StructField("montant", DoubleType()),
    StructField("devise", StringType()),
    StructField("date", StringType()),
    StructField("lieu", StringType()),
    StructField("moyen_paiement", StringType())
])

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "transactions") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()


df = df.select(from_json(col("value").cast("string"), schema).alias("d")).select("d.*")

df = df.filter(col("moyen_paiement") != "erreur") \
       .filter(col("lieu").isNotNull()) \
       .withColumn("montant_eur", col("montant") * 0.92) \
       .withColumn("date_ts", to_timestamp("date")) \
       .withColumn("date_paris", from_utc_timestamp(col("date_ts"), "Europe/Paris"))

query_minio = df.writeStream \
    .format("parquet") \
    .option("path", "s3a://warehouse/transactions") \
    .option("checkpointLocation", "s3a://warehouse/checkpoints") \
    .outputMode("append") \
    .trigger(processingTime='10 seconds') \
    .start()



query_console = df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .start()

query_minio.awaitTermination()
query_console.awaitTermination()
