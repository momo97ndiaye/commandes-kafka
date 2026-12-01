# Une image par service : docker build --build-arg MODULE=order-service .
FROM maven:3.9-eclipse-temurin-17 AS build
ARG MODULE
WORKDIR /app
COPY pom.xml .
COPY order-service/pom.xml order-service/
COPY stock-service/pom.xml stock-service/
COPY gateway/pom.xml gateway/
COPY ${MODULE}/src ${MODULE}/src
RUN mvn -B -q -pl ${MODULE} -am package -DskipTests

FROM eclipse-temurin:17-jre
ARG MODULE
WORKDIR /app
COPY --from=build /app/${MODULE}/target/${MODULE}-0.1.0.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
