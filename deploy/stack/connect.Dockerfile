# quay.io/debezium/connect has the JMX agent's switch (ENABLE_JMX_EXPORTER, port 9404) in its
# entrypoint but not the agent jar. Add it, pinned, and let the switch load it.
FROM quay.io/debezium/connect:3.7.1.Final
ARG JMX_AGENT_VERSION=1.0.1
# SHA-256 of the Maven Central jar (computed from the download; the SHA-1 there matches f9c53eb0...)
ARG JMX_AGENT_SHA256=7d61f737fd661610ccc14aea79764faa1ea94a340cbc8f0029b3d2edea3d80c1
# /kafka/libs is world-writable in this image, so the build stays the image's `kafka` user.
RUN set -eu; \
    jar="/kafka/libs/jmx_prometheus_javaagent-${JMX_AGENT_VERSION}.jar"; \
    curl -fsSL -o "$jar" "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_AGENT_VERSION}/jmx_prometheus_javaagent-${JMX_AGENT_VERSION}.jar"; \
    echo "${JMX_AGENT_SHA256}  ${jar}" | sha256sum -c -
