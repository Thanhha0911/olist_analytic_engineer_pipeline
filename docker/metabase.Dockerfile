FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
RUN apt-get update && apt-get install -y wget curl
RUN wget https://downloads.metabase.com/v0.49.1/metabase.jar -O metabase.jar
RUN mkdir -p /plugins
RUN wget https://github.com/motherduckdb/metabase_duckdb_driver/releases/latest/download/duckdb.metabase-driver.jar -O /plugins/duckdb.metabase-driver.jar
ENV MB_PLUGINS_DIR=/plugins
ENV MB_DB_TYPE=h2
EXPOSE 3000
CMD ["java", "-jar", "metabase.jar"]
