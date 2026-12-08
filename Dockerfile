FROM maven:3.9-eclipse-temurin-21 AS build
ARG SERVICE
WORKDIR /workspace
COPY pom.xml .
COPY event-contracts ./event-contracts
COPY orders-service ./orders-service
COPY loyalty-service ./loyalty-service
COPY integration-tests/pom.xml ./integration-tests/pom.xml
RUN mvn -B -ntp -pl "$SERVICE" -am -DskipTests package \
    && cp "$SERVICE"/target/*-exec.jar /service.jar

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /service.jar .
USER 10001
ENTRYPOINT ["java", "-jar", "/app/service.jar"]
