FROM apache/airflow:2.10.4-python3.12

USER airflow

RUN pip install --no-cache-dir \
    beautifulsoup4==4.15.0 \
    feedparser==6.0.14 \
    psycopg[binary]==3.3.10

ENV PYTHONPATH="/opt/airflow/src"
