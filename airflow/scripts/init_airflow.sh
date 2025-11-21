#!/bin/bash
set -e

echo "Migrating Airflow DB..."
airflow db migrate

echo "Adding Spark connection..."
airflow connections delete spark_default || true
airflow connections add spark_default \
  --conn-type spark \
  --conn-host spark-master \
  --conn-port 7077

echo "Creating admin user..."
airflow users create --username admin --password admin \
  --firstname Admin --lastname User --role Admin \
  --email admin@example.com || true

echo "Init script complete."
