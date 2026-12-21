# Packages jars Maven has already built. From the repo root:
#   mvn -B package -pl pipelines/green/app -am -DskipTests
#   docker build -f pipelines/green/app/Dockerfile -t xenny-green:dev .
FROM eclipse-temurin:25-jre
WORKDIR /app
# Dependencies first: they change less often than our code, so this layer is usually cached.
COPY pipelines/green/app/target/lib/ lib/
COPY pipelines/green/app/target/green-*.jar green.jar
USER 1000
# Avro only loads generated classes from trusted packages. RocksDB (the cleaner's state store) loads a
# native library. The stage to run is the container's argument: "ingest" or "clean" ("--once" to stop when
# caught up), or "finish" to end a batch.
ENTRYPOINT ["java", "-Dorg.apache.avro.SERIALIZABLE_PACKAGES=xenny", "--enable-native-access=ALL-UNNAMED", \
            "-cp", "green.jar:lib/*", "xenny.Main"]
