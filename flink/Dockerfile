# syntax=docker/dockerfile:1
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml ./
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn --batch-mode --quiet package

FROM flink:1.20.3-scala_2.12-java17
COPY --from=build /build/target/sales-stream.jar /opt/flink/usrlib/sales-stream.jar
