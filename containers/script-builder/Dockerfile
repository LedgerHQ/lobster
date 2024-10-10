# This docker file is used to build an image of lobster script
# The script is packaged with all dependencies and runs in a JVM

# docker build -f containers/script-builder/Dockerfile --build-arg SCRIPT_PATH="./bin/demo.sc" .
# the script can run with `docker run <image_id>`

FROM docker.io/sbtscala/scala-sbt:eclipse-temurin-alpine-22_36_1.10.2_3.5.1 As lobster-builder

WORKDIR /app

COPY ../../project project/
COPY ../../build.sbt ./
COPY ../../src src/

RUN sbt clean compile test assembly

FROM docker.io/virtuslab/scala-cli:1.5.1 as script-builder

WORKDIR /app

ARG SCRIPT_PATH
RUN set -x && FILENAME=$(basename ${SCRIPT_PATH})
COPY ${SCRIPT_PATH} /app/${FILENAME}
COPY --from=lobster-builder /app/target/lobster-uber.jar /app/lobster-uber.jar

# we could also build a GraalVM native image here, but it takes a lot of time, so keep on JVM
RUN scala-cli --power package /app/${FILENAME} -o script --assembly --extra-jar "./lobster-uber.jar"

FROM ghcr.io/ledgerhq/debian-jdk:18

WORKDIR /app

COPY --from=script-builder /app/script /app/script

ENTRYPOINT ["/app/script"]