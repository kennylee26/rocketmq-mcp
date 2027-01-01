FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build

COPY pom.xml ./
RUN mvn -B dependency:go-offline

COPY src ./src
RUN mvn -B clean package

FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=build /build/target/rocketmq-mcp-*-shaded.jar /app/rocketmq-mcp.jar

# stdio MCP server: no HTTP port exposed. Use non-root user for hygiene.
USER nobody
ENTRYPOINT ["java", "-jar", "/app/rocketmq-mcp.jar"]
