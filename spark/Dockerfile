FROM apache/spark:3.5.1

WORKDIR /opt/spark-apps

COPY spark_streaming_to_minio.py .
COPY read_from_minio.py .

CMD ["sleep", "infinity"]
