FROM --platform=linux/amd64 flink:1.20.0

COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

RUN apt-get update -y && \
    apt-get install -y --no-install-recommends python3 python3-dev && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/bin/python3 /usr/bin/python

RUN uv pip install --system --break-system-packages \
    --python /usr/bin/python3 \
    apache-flink==1.20.0

RUN uv pip install --system --break-system-packages \
    --python /usr/bin/python3 \
    "setuptools<80"

ENV FLINK_LIB=/opt/flink/lib
RUN set -eux; \
    cd "$FLINK_LIB"; \
    curl -fsSL -o flink-sql-connector-kafka-3.3.0-1.20.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar; \
    curl -fsSL -o flink-connector-jdbc-3.3.0-1.20.jar \
      https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.3.0-1.20/flink-connector-jdbc-3.3.0-1.20.jar; \
    curl -fsSL -o postgresql-42.7.4.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
