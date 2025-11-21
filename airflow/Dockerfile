# FROM apache/airflow:2.7.1-python3.11
#
# # Switch to root only for OS-level installs
# USER root
#
# RUN apt-get update \
#   && apt-get install -y --no-install-recommends default-jdk python3-dev build-essential \
#   && apt-get clean \
#   && rm -rf /var/lib/apt/lists/*
#
# # Switch back to airflow for pip installs (Airflow's guideline)
# USER airflow
#
# RUN pip install --no-cache-dir pyspark==3.4.1 apache-airflow-providers-apache-spark
#
# # Make sure the airflow binary is on PATH (this is usually automatic, but let's be explicit)
# ENV PATH="/home/airflow/.local/bin:${PATH}"
#
# # Optional: Spark app folder for your DAGs
# USER root
# RUN mkdir -p /opt/spark-apps && chown -R airflow: /opt/spark-apps
# USER airflow

# FROM apache/airflow:2.7.1-python3.11
#
# # Switch to root to install system packages
# USER root
#
# RUN apt-get update \
#   && apt-get install -y --no-install-recommends default-jdk python3-dev build-essential \
#   && apt-get clean \
#   && rm -rf /var/lib/apt/lists/*
#
# # Return to airflow user to install Python dependencies
# USER airflow
#
# # Install under airflow user's environment (this keeps airflow CLI intact)
# RUN pip install --user --no-cache-dir pyspark==3.4.1 apache-airflow-providers-apache-spark
#
# # Ensure ~/.local/bin is in PATH (where pip --user installs binaries)
# ENV PATH="/home/airflow/.local/bin:${PATH}"
#
# # Optional spark app folder
# USER root
# RUN mkdir -p /opt/spark-apps && chown -R airflow: /opt/spark-apps
# USER airflow

# FROM apache/airflow:2.7.1-python3.11
#
# # Switch to root to install system packages
# USER root
#
# RUN apt-get update \
#   && apt-get install -y --no-install-recommends \
#   default-jdk \
#   python3-dev \
#   build-essential \
#   && apt-get clean \
#   && rm -rf /var/lib/apt/lists/*
#
# # Set JAVA_HOME
# ENV JAVA_HOME=/usr/lib/jvm/default-java
#
# # Create spark apps folder
# RUN mkdir -p /opt/spark-apps && chown -R airflow:root /opt/spark-apps
#
# # Switch back to airflow user
# USER airflow
#
# # Install Python packages in the same environment as airflow
# RUN pip install --no-cache-dir \
#   pyspark==3.4.1 \
#   apache-airflow-providers-apache-spark
#
# # Verify airflow is still accessible
# RUN airflow version

FROM apache/airflow:2.7.1-python3.11

USER root

RUN apt-get update \
  && apt-get install -y --no-install-recommends \
  default-jdk \
  procps \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

RUN mkdir -p /opt/spark-apps && chown -R airflow:root /opt/spark-apps

USER airflow

# Install dependencies
RUN pip install --no-cache-dir \
  "apache-airflow-providers-apache-spark" \
  "pandas" \
  "sqlalchemy" \
  "psycopg2-binary" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.7.1/constraints-3.11.txt"

# Install Spark
RUN pip install --no-cache-dir pyspark==3.5.1
