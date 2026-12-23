FROM eclipse-temurin:17-jre-jammy AS jre
FROM apache/airflow:2.10.5-python3.11
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH="/opt/java/openjdk/bin:${PATH}" \
    PYSPARK_PYTHON=python
RUN pip install --no-cache-dir "apache-airflow==2.10.5" "pyspark==3.5.3" \
    "boto3==1.35.99" "confluent-kafka==2.15.0" \
    && mkdir -p /home/airflow/s3-jars \
    && curl -fsSL --retry 3 -o /home/airflow/s3-jars/hadoop-aws.jar https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -fsSL --retry 3 -o /home/airflow/s3-jars/aws-java-sdk-bundle.jar https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
