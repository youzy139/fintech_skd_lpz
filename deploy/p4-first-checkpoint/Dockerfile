FROM apache/flink:2.2.1-scala_2.12-java17 AS upstream

FROM python:3.12.10-slim-bookworm AS source
WORKDIR /build
COPY deploy/p4-first-checkpoint/patch_scheduler.py .
ADD https://repo.maven.apache.org/maven2/org/apache/flink/flink-runtime/2.2.1/flink-runtime-2.2.1-sources.jar /build/flink-runtime-sources.jar
RUN python patch_scheduler.py flink-runtime-sources.jar CheckpointCoordinator.java

FROM eclipse-temurin:17-jdk AS compile
WORKDIR /build
COPY --from=upstream /opt/flink/lib/ /build/lib/
COPY --from=source /build/CheckpointCoordinator.java /build/
RUN javac --release 17 -cp 'lib/*' -d classes CheckpointCoordinator.java \
    && jar uf lib/flink-dist-2.2.1.jar -C classes .

FROM upstream
COPY --from=compile /build/lib/flink-dist-2.2.1.jar /opt/flink/lib/flink-dist-2.2.1.jar
