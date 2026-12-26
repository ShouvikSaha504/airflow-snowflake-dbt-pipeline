FROM apache/airflow:3.4.1-python3.12

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir \
    "apache-airflow==3.4.1" \
    -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"
#FArSBeclN0U2pZLk5la78_EJRZUgFZvYnYEDbE_2PhI=