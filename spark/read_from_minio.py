import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, from_utc_timestamp

# Configuration Hadoop pour Windows
os.environ['HADOOP_HOME'] = "C:\\Hadoop"
sys.path.append("C:\\Hadoop\\bin")
os.environ['PATH'] += os.pathsep + "C:\\Hadoop\\bin"

print("Démarrage de Spark pour la lecture...")

spark = SparkSession.builder \
    .appName("LireTransactionsMinIO") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minio") \
    .config("spark.hadoop.fs.s3a.secret.key", "minio123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

chemin_minio = "s3a://warehouse/transactions"

try:
    print(f"Lecture des données depuis : {chemin_minio}")

    # Lecture Parquet depuis MinIO
    df_archive = spark.read.parquet(chemin_minio)


    # Aperçu général
    print("\n--- APERÇU DES DONNÉES STOCKÉES ---")
    df_archive.show(20, truncate=False)

    # Aperçu détaillé avec colonnes imbriquées
    print("\n--- APERÇU DES TRANSACTIONS AVEC DETAILS ET UTILISATEUR ---")
    df_archive.select(
        "id_transaction",
        "type_transaction",
        "montant",
        "montant_eur",
        "date_paris",
        "lieu",
        "moyen_paiement",
        "details.produit",
        "details.quantite",
        "details.prix_unitaire",
        "utilisateur.id_utilisateur",
        "utilisateur.nom",
        "utilisateur.adresse",
        "utilisateur.email"
    ).show(20, truncate=False)

    # Nombre total de transactions
    total = df_archive.count()
    print(f"\nNombre total de transactions archivées : {total}")

except Exception as e:
    print(f"\nErreur : Impossible de lire le fichier. Avez-vous bien écrit en Parquet ?\n{e}")

print("Fin du programme.")
