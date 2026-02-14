# ===== BUILD =====
FROM maven:3.9.6-eclipse-temurin-17 AS build

WORKDIR /app
COPY pom.xml .
COPY chat-client ./chat-client
COPY chat-filter ./chat-filter
COPY common-lib ./common-lib

RUN mvn clean package -DskipTests

# ===== RUNTIME =====
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /app/chat-client/target/chat-client-*.jar chat-client.jar
COPY --from=build /app/chat-filter/target/chat-filter-*.jar chat-filter.jar