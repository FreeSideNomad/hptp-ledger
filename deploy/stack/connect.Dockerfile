# quay.io/debezium/connect has the JMX agent's switch (ENABLE_JMX_EXPORTER, port 9404) in its
# entrypoint but not the agent jar. Add it, pinned, and let the switch load it.
FROM quay.io/debezium/connect:3.7.1.Final
ARG JMX_AGENT_VERSION=1.0.1
# Maven Central publishes the jar's SHA-1 only; to pin SHA-256 instead:
#   curl -fsSL <url> | shasum -a 256
ARG JMX_AGENT_SHA1=f9c53eb0aa1828c3c9cd7647238563e43a4ed68c
# /kafka/libs is world-writable in this image, so the build stays the image's `kafka` user.
RUN set -eu; \
    jar="/kafka/libs/jmx_prometheus_javaagent-${JMX_AGENT_VERSION}.jar"; \
    curl -fsSL -o "$jar" "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_AGENT_VERSION}/jmx_prometheus_javaagent-${JMX_AGENT_VERSION}.jar"; \
    echo "${JMX_AGENT_SHA1}  ${jar}" | sha1sum -c -
