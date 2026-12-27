FROM eclipse-temurin:21-jdk-jammy AS build
# The wrapper pins the zip checksum and otherwise falls back to tar.gz.
RUN apt-get update && apt-get install -y --no-install-recommends unzip
WORKDIR /src
COPY . .
ARG SERVICE
RUN --mount=type=cache,target=/root/.m2 \
    ./mvnw -B -ntp -pl "services/$SERVICE" -am -Dmaven.test.skip=true package && \
    cp services/"$SERVICE"/target/*-SNAPSHOT.jar /app.jar

FROM eclipse-temurin:21-jre-jammy AS base
WORKDIR /app
USER 10001:10001

FROM base AS runtime
COPY --from=build /app.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
