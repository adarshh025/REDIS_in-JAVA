# syntax=docker/dockerfile:1
FROM maven:3.9.6-eclipse-temurin-17 AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn -q -DskipTests package

FROM eclipse-temurin:17-jre-alpine
LABEL org.opencontainers.image.title="Redis in Java"
LABEL org.opencontainers.image.authors="Adarsh Aher (https://github.com/adarshh025)"
WORKDIR /app
COPY --from=build /app/target/redis-in-java.jar /app/redis-in-java.jar
EXPOSE 6379
ENTRYPOINT ["java", "-jar", "/app/redis-in-java.jar"]
CMD ["--port", "6379"]
