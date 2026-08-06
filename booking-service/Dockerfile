FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY common-events/pom.xml common-events/pom.xml
COPY booking-service/pom.xml booking-service/pom.xml
COPY fleet-service/pom.xml fleet-service/pom.xml
RUN mvn -q -pl common-events,booking-service -am -o dependency:go-offline || true
COPY common-events common-events
COPY booking-service booking-service
RUN mvn -q -pl booking-service -am -DskipTests package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/booking-service/target/booking-service-0.1.0.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java","-jar","app.jar"]
