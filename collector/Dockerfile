FROM eclipse-temurin:21-jdk AS build
WORKDIR /app
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY contracts contracts
COPY collector collector
COPY handler/pom.xml handler/pom.xml
RUN chmod +x mvnw && ./mvnw -B -pl collector -am package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd --system --uid 10001 app
USER app
COPY --from=build /app/collector/target/app.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
