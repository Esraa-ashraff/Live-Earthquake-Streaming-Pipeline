FROM eclipse-temurin:8-jdk

ENV FLUME_VERSION=1.11.0
ENV FLUME_HOME=/opt/flume
ENV PATH=$PATH:$FLUME_HOME/bin

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
    && curl -fsSL "https://archive.apache.org/dist/flume/${FLUME_VERSION}/apache-flume-${FLUME_VERSION}-bin.tar.gz" -o /tmp/flume.tar.gz \
    && tar -xzf /tmp/flume.tar.gz -C /opt \
    && mv /opt/apache-flume-${FLUME_VERSION}-bin ${FLUME_HOME} \
    && rm -f /tmp/flume.tar.gz \
    && cp ${FLUME_HOME}/conf/flume-env.sh.template ${FLUME_HOME}/conf/flume-env.sh \
    && echo 'export JAVA_HOME=/opt/java/openjdk' >> ${FLUME_HOME}/conf/flume-env.sh \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

WORKDIR ${FLUME_HOME}
CMD ["flume-ng", "version"]
