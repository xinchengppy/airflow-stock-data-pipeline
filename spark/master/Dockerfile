FROM bde2020/spark-base:3.3.0-hadoop3.3

LABEL maintainer="Gezim Sejdiu <g.sejdiu@gmail.com>, Giannis Mouchakis <gmouchakis@gmail.com>"

COPY master.sh /

RUN wget https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.2/hadoop-aws-3.3.2.jar \
    && wget https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.11.1026/aws-java-sdk-bundle-1.11.1026.jar \
    && mv hadoop-aws-3.3.2.jar /spark/jars/ \
    && mv aws-java-sdk-bundle-1.11.1026.jar /spark/jars/
# Downloads Hadoop AWS JARs (for S3/MinIO integration) from Maven repository and moves them to /spark/jars/. 
# This enables Spark to read/write to MinIO (e.g., in your PySpark scripts). The RUN command executes during build time, not runtime.

ENV SPARK_MASTER_PORT 7077
ENV SPARK_MASTER_WEBUI_PORT 8080
ENV SPARK_MASTER_LOG /spark/logs
# Sets environment variables for the container. These configure Spark ports and log paths
# (e.g., master listens on port 7077, web UI on 8080, logs to /spark/logs).

EXPOSE 8080 7077 6066

CMD ["/bin/bash", "/master.sh"]
# The default command when the container starts. It runs the master.sh script in a bash shell. This launches the Spark master process.