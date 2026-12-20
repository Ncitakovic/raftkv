# syntax=docker/dockerfile:1

# ---- build ----
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q package -DskipTests

# ---- runtime ----
FROM eclipse-temurin:21-jre
# Run as an unprivileged user; the data directory is the only writable path. The user ID is fixed and
# given as a number, so Kubernetes can check runAsNonRoot without knowing the user name.
RUN groupadd --system --gid 10001 raftkv \
    && useradd --system --uid 10001 --gid raftkv --no-create-home raftkv \
    && mkdir -p /var/lib/raftkv && chown raftkv:raftkv /var/lib/raftkv
USER 10001:10001
WORKDIR /app
COPY --from=build /src/target/raftkv.jar /app/raftkv.jar

ENV RAFTKV_PORT=50051 \
    RAFTKV_DATA_DIR=/var/lib/raftkv
# 50051: client API; 50052: node-to-node Raft service (used only in a cluster)
EXPOSE 50051 50052
VOLUME ["/var/lib/raftkv"]

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/raftkv.jar"]
