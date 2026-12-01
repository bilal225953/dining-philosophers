# syntax=docker/dockerfile:1
# Image de discovery-server, en deux étapes. Le contexte de build est la racine du dépôt :
#   docker build -f discovery-server/Dockerfile -t discovery-server .
# (docker compose le fait tout seul)

# Étape 1 : compiler avec le wrapper Maven (JDK complet). Le cache de ~/.m2 évite de tout retélécharger.
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 \
    ./mvnw -q -B -pl discovery-server -am -DskipTests package

# Étape 2 : seulement le JRE et le jar, sans Maven ni sources.
FROM eclipse-temurin:21-jre
RUN useradd --system --no-create-home app
WORKDIR /app
COPY --from=build /src/discovery-server/target/discovery-server-*.jar app.jar
USER app
EXPOSE 8761
# JAVA_OPTS (heap, etc.) vient de docker-compose.yml ; exec pour que java reçoive SIGTERM
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
