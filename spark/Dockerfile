FROM apache/spark:3.5.1

WORKDIR /opt/spark-apps

COPY spark_streaming_to_minio.py /opt/spark-apps/

USER root
RUN apt-get update && apt-get install -y python3 python3-pip

RUN pip3 install pyspark

CMD ["sleep", "infinity"]
