ARG DEBEZIUM_VERSION=3.2
FROM quay.io/debezium/server:${DEBEZIUM_VERSION}

LABEL org.opencontainers.image.source="https://github.com/planetscale/debezium-connector-planetscale"
LABEL org.opencontainers.image.description="Debezium Server with PlanetScale Connector"
LABEL org.opencontainers.image.licenses="Apache-2.0"

# Java4Shell (CVE-2026-114938, RHSA-2026:100567): the upstream quay.io/debezium/server:<x.y>
# tags of older streams are not rebuilt, so their bundled OpenJDK stays vulnerable. Update the
# OpenJDK RPMs from the UBI 8 repositories that ship in the base image, and fail the build if
# the result is older than the first fixed Red Hat build.
ARG MIN_JAVA_VERSION=21.0.13.1.2
USER root
RUN microdnf -y update java-21-openjdk java-21-openjdk-headless java-21-openjdk-devel \
 && microdnf clean all \
 && JAVA_RPM_VERSION="$(rpm -q --qf '%{VERSION}' java-21-openjdk-headless)" \
 && echo "java-21-openjdk-headless ${JAVA_RPM_VERSION} (minimum ${MIN_JAVA_VERSION})" \
 && printf '%s\n%s\n' "${MIN_JAVA_VERSION}" "${JAVA_RPM_VERSION}" | sort -V -C
USER jboss

COPY debezium-planetscale/build/libs/planetscale-debezium-adapter-*.jar /debezium/lib/
# Note: .dockerignore excludes the -all.jar variant
