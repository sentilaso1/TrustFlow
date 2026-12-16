FROM apache/airflow:3.4.1-python3.12

ARG AIRFLOW_CONSTRAINTS_URL="https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && arch="$(dpkg --print-architecture)" \
    && ln -sfn "/usr/lib/jvm/java-21-openjdk-${arch}" /usr/lib/jvm/java-21-openjdk \
    && test -x /usr/lib/jvm/java-21-openjdk/bin/java \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk

USER airflow
RUN python -c "import urllib.request; lines = urllib.request.urlopen('${AIRFLOW_CONSTRAINTS_URL}', timeout=60).read().decode('utf-8').splitlines(); open('/tmp/constraints.txt', 'w', encoding='utf-8').write('\n'.join(line for line in lines if not line.lower().startswith('pyspark==')) + '\n')" \
    && pip install --no-cache-dir \
        --constraint /tmp/constraints.txt \
        "apache-airflow-providers-amazon==9.42.0" \
        "apache-airflow-providers-postgres==7.1.2" \
        "apache-airflow-providers-standard==1.22.1" \
        "pyspark==3.5.2" \
        "psycopg[binary]" \
        "pyarrow" \
        "statsd" \
    && rm -f /tmp/constraints.txt

RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
        "dbt-core==1.9.1" \
        "dbt-postgres==1.9.0" \
        "dbt-redshift==1.9.0"

ENV PYTHONPATH="/opt/trustflow" \
    DBT_BIN="/home/airflow/dbt-venv/bin/dbt"
