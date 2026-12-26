# Spark, Delta and the Python libraries in fixed versions, so the numbers can be measured again
FROM apache/spark:4.3.0-scala2.13-java21-python3-ubuntu
USER root
RUN pip install --no-cache-dir pandas==2.3.3 pyarrow==21.0.0
# Lets Spark fetch Delta with everything it needs, once, instead of at every start
RUN /opt/spark/bin/spark-submit --packages io.delta:delta-spark_4.3_2.13:4.5.0 \
      --class none none.jar >/tmp/fetch.log 2>&1; \
    cp /root/.ivy2*/jars/io.delta_*.jar /opt/spark/jars/ || (cat /tmp/fetch.log; exit 1)
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip TZ=UTC
WORKDIR /benchmarks
ENTRYPOINT ["python3"]
