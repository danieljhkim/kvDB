# Multi-stage build for Coordinator. Maven 3.9.16 / Temurin 21 (pinned 2026-08-22).
FROM maven:3.10.0-eclipse-temurin-26-noble@sha256:69a6c37f0a91fca2c9d0cdd684c9c0ea7b1bc00d4196749c24440b2e02ad163d AS builder

WORKDIR /build

# Copy the entire project
COPY . .

# Build the project and package the coordinator module
RUN mvn clean package -DskipTests -pl kv.coordinator -am

# Runtime stage. Temurin 21.0.12_8 JRE (pinned 2026-08-22).
FROM eclipse-temurin:21.0.12.1_1-jre-resolute@sha256:e9a838377dc3719c0a0e7d1ac2e13d6f49c5cacd643f9a22024845736bb00ad9

WORKDIR /app

# Copy the built JAR from builder stage
COPY --from=builder /build/kv.coordinator/target/kv-coordinator.jar /app/Coordinator.jar

EXPOSE 9000

# Use shell form to allow environment variable expansion
CMD java -Dkvdb.env=${KVDB_ENV:-docker} -jar Coordinator.jar
