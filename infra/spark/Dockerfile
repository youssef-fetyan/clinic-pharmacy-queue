FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root

# Install psycopg2-binary (no pip cache) so Spark foreachBatch can run PostgreSQL UPSERT / ON CONFLICT
RUN pip install --no-cache-dir psycopg2-binary==2.9.10

# Pre-download Spark 3.5.7 Kafka Structured Streaming JARs into /opt/spark/jars/
# so spark-submit requires zero --packages runtime downloads and avoids Ivy lockfile collisions.
# All PostgreSQL writes use psycopg2 (Spark JDBC is not used).
ARG MAVEN_CENTRAL=https://repo1.maven.org/maven2
RUN set -eux; \
    cd /opt/spark/jars; \
    curl -fsSLO "${MAVEN_CENTRAL}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.7/spark-sql-kafka-0-10_2.12-3.5.7.jar"; \
    curl -fsSLO "${MAVEN_CENTRAL}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.7/spark-token-provider-kafka-0-10_2.12-3.5.7.jar"; \
    curl -fsSLO "${MAVEN_CENTRAL}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar"; \
    curl -fsSLO "${MAVEN_CENTRAL}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"; \
    chmod 644 \
      spark-sql-kafka-0-10_2.12-3.5.7.jar \
      spark-token-provider-kafka-0-10_2.12-3.5.7.jar \
      kafka-clients-3.4.1.jar \
      commons-pool2-2.11.1.jar
