FROM apache/airflow:2.10.4-python3.11

ENV PYTHONPATH="/opt/airflow:/opt/airflow/plugins" \
    AIRFLOW__CORE__LOAD_EXAMPLES="False" \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:////opt/airflow/data/airflow.db"

USER root

RUN mkdir -p /opt/airflow/data && chown -R airflow:0 /opt/airflow/data

COPY requirements.txt /requirements.txt
RUN python -m pip install --no-cache-dir -r /requirements.txt

COPY --chown=airflow:0 dags /opt/airflow/dags
COPY --chown=airflow:0 include /opt/airflow/include
COPY --chown=airflow:0 plugins /opt/airflow/plugins
COPY --chown=airflow:0 tests /opt/airflow/tests