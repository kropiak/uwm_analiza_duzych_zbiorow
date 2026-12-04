FROM spark:4.1.4-scala2.13-java17-ubuntu

USER root

# Instalacja Python 3.11 (z PPA deadsnakes — Ubuntu 22.04 domyślnie ma Pythona 3.10) oraz venv
RUN set -ex; \
    apt-get update; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends software-properties-common; \
    add-apt-repository -y ppa:deadsnakes/ppa; \
    apt-get update; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends python3.11 python3.11-venv; \
    rm -rf /var/lib/apt/lists/*

RUN mkdir -p /home/spark /opt/spark/work-dir /opt/venv; \
    usermod -d /home/spark spark; \
    chown -R spark:spark /home/spark /opt/spark/work-dir /opt/venv

USER spark
WORKDIR /opt/spark/work-dir/lab_09

ENV HOME=/home/spark
ENV VIRTUAL_ENV=/opt/venv
ENV PATH="${VIRTUAL_ENV}/bin:${PATH}"
ENV PYSPARK_PYTHON="${VIRTUAL_ENV}/bin/python"
ENV PYSPARK_DRIVER_PYTHON="${VIRTUAL_ENV}/bin/python"

COPY --chown=spark:spark requirements_streaming.txt /tmp/requirements_streaming.txt
RUN python3.11 -m venv "${VIRTUAL_ENV}" \
    && "${VIRTUAL_ENV}/bin/pip" install --no-cache-dir --upgrade pip \
    && "${VIRTUAL_ENV}/bin/pip" install --no-cache-dir -r /tmp/requirements_streaming.txt \
    && rm -f /tmp/requirements_streaming.txt

# Pre-caching JAR-ów Delta Lake 4.4.1 oraz Spark-Kafka 4.1.4 w ~/.ivy2*
RUN python3 -c "from pyspark.sql import SparkSession; \
from delta import configure_spark_with_delta_pip; \
builder = SparkSession.builder.master('local[1]').appName('precache') \
    .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension') \
    .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'); \
spark = configure_spark_with_delta_pip( \
    builder, \
    extra_packages=['org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4'] \
).getOrCreate(); \
spark.range(1).write.format('delta').mode('overwrite').save('/tmp/precache_delta'); \
spark.stop()" && rm -rf /tmp/precache_delta

EXPOSE 8888 4040

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--NotebookApp.token=''", "--NotebookApp.password=''"]
