FROM jupyter/all-spark-notebook:spark-3.5.0
USER root
RUN pip install --no-cache-dir great-expectations==0.18.22 mlflow==2.17.2 kafka-python-ng==2.2.3 delta-spark==3.0.0 psycopg2-binary==2.9.10
COPY runtime/jars/*.jar /usr/local/spark/jars/
WORKDIR /app
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python"]

