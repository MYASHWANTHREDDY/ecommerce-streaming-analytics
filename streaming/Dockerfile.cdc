# Separate image from streaming/Dockerfile (the existing Avro pipeline), pinned to
# Spark 4.1.0 specifically -- Delta Lake 4.1.0's own release notes say it's built
# against Spark 4.1.0 (tested back-compat to 4.0.1 only); the main image's 4.1.2 isn't
# mentioned anywhere in Delta's compatibility docs, so this job doesn't risk it. See
# docs/implementation-plan.md's Phase 0 entry for the verification evidence.
FROM apache/spark:4.1.0-python3
USER root
# pyspark pinned explicitly, not left to delta-spark's own unbounded
# "pyspark>=4.0.1" dependency -- that resolved to pyspark 4.2.1 (confirmed by actually
# building this image once and inspecting pip's install log), which would have put a
# newer Python driver against this image's actual Spark 4.1.0 JVM than Delta was
# verified against. Pinning to the exact JVM version avoids the mismatch outright.
RUN pip install --no-cache-dir pyspark==4.1.0 delta-spark==4.1.0
COPY streaming/stream_cdc_bronze.py streaming/stream_cdc_silver.py /opt/spark-app/
WORKDIR /opt/spark-app
USER spark
