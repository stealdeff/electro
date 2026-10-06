FROM eclipse-temurin:19

ENV MB_PLUGINS_DIR=/home/plugins

RUN mkdir -p ${MB_PLUGINS_DIR}

ADD https://downloads.metabase.com/v0.52.13/metabase.jar /home/metabase.jar

ADD https://github.com/motherduckdb/metabase_duckdb_driver/releases/download/0.2.12/duckdb.metabase-driver.jar ${MB_PLUGINS_DIR}/duckdb.metabase-driver.jar

RUN chmod 744 ${MB_PLUGINS_DIR}/duckdb.metabase-driver.jar

EXPOSE 3000

CMD ["java", "-jar", "/home/metabase.jar"]
