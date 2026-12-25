FROM maven:3.9-eclipse-temurin-21-alpine AS build
WORKDIR /app
RUN printf '%s\n' \
  '<settings><mirrors><mirror>' \
  '<id>google-maven-central</id>' \
  '<name>GCS Maven Central mirror</name>' \
  '<url>https://maven-central.storage-download.googleapis.com/maven2/</url>' \
  '<mirrorOf>central</mirrorOf>' \
  '</mirror></mirrors></settings>' > /tmp/maven-settings.xml
COPY pom.xml .
COPY src src
RUN mvn -B -q -s /tmp/maven-settings.xml -DskipTests -Daether.connector.http.retryHandler.count=5 package

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
RUN addgroup -S tomato && adduser -S tomato -G tomato
USER tomato
COPY --from=build /app/target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-Duser.timezone=UTC", "-Xms64m", "-Xmx192m", "-XX:MaxMetaspaceSize=180m", "-XX:MaxDirectMemorySize=24m", "-XX:ReservedCodeCacheSize=32m", "-Xss256k", "-XX:+UseSerialGC", "-XX:+TieredCompilation", "-XX:TieredStopAtLevel=1", "-XX:+ExitOnOutOfMemoryError", "-jar", "/app/app.jar"]
