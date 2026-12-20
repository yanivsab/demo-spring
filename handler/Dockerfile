FROM eclipse-temurin:21-jdk AS build
WORKDIR /app
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY contracts contracts
COPY collector/pom.xml collector/pom.xml
COPY handler handler
RUN chmod +x mvnw && ./mvnw -B -pl handler -am package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
RUN useradd --system --uid 10001 app
USER app
COPY --from=build /app/handler/target/app.jar app.jar
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
