# Spark 3.5.3 with Java 17.
FROM apache/spark:3.5.3

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-pip \
    && pip3 install --no-cache-dir "pymongo==4.10.1" \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/app
COPY stream.py /opt/app/stream.py
RUN mkdir -p /opt/app/checkpoints /home/spark/.ivy2 \
    && chown -R spark:spark /opt/app /home/spark
USER spark
