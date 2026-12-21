FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN mvn -B package
FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd -r -u 10001 app && mkdir -p /app/data && chown -R app /app
COPY --from=build /src/target/risk-event-lab-0.1.0.jar app.jar
USER 10001
EXPOSE 8089
ENV SERVER_ADDRESS=0.0.0.0
ENTRYPOINT ["java","-jar","app.jar"]
