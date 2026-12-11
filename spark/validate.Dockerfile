# Validation image: the transform (Spark + Iceberg) image plus Postgres/Mongo clients, so the record traces
# can read the source systems. `spark_image` is passed by compose as additional_contexts: service:transform.
FROM spark_image
USER root
RUN pip3 install --no-cache-dir "psycopg[binary]==3.2.3" pymongo==4.10.1
USER spark
COPY spark/jobs/ /app/jobs/
CMD ["/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", "2g", "/app/jobs/validate.py"]
