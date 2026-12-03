FROM apache/airflow:3.4.0
RUN mkdir -p /home/airflow/.config/gcloud /home/airflow/.dbt
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "minio==7.2.20" \
    "google-cloud-bigquery" \
    "pyarrow" \
    "dbt-bigquery==1.12.4"