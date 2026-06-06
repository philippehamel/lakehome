ARG SPARK_VERSION
FROM apache/spark:${SPARK_VERSION}
USER root
ARG ICEBERG_CLIENT_VERSION
ARG MAVEN_BASE=https://repo1.maven.org/maven2/org/apache/iceberg
RUN set -eux; \
    wget -q -P /tmp/iceberg \
        "${MAVEN_BASE}/iceberg-aws-bundle/${ICEBERG_CLIENT_VERSION}/iceberg-aws-bundle-${ICEBERG_CLIENT_VERSION}.jar" \
        "${MAVEN_BASE}/iceberg-aws-bundle/${ICEBERG_CLIENT_VERSION}/iceberg-aws-bundle-${ICEBERG_CLIENT_VERSION}.jar.sha512" \
        "${MAVEN_BASE}/iceberg-spark-runtime-3.5_2.12/${ICEBERG_CLIENT_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_CLIENT_VERSION}.jar" \
        "${MAVEN_BASE}/iceberg-spark-runtime-3.5_2.12/${ICEBERG_CLIENT_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_CLIENT_VERSION}.jar.sha512"; \
    \
    cd /tmp/iceberg; \
    echo "$(cat iceberg-aws-bundle-${ICEBERG_CLIENT_VERSION}.jar.sha512)  iceberg-aws-bundle-${ICEBERG_CLIENT_VERSION}.jar" | sha512sum -c -; \
    echo "$(cat iceberg-spark-runtime-3.5_2.12-${ICEBERG_CLIENT_VERSION}.jar.sha512)  iceberg-spark-runtime-3.5_2.12-${ICEBERG_CLIENT_VERSION}.jar" | sha512sum -c -; \
    \
    mv /tmp/iceberg/*.jar /opt/spark/jars/; \
    rm -rf /tmp/iceberg
COPY log4j2.properties /opt/spark/conf/log4j2.properties
USER spark