# FROM apache/airflow:2.7.1
# USER root
# # Install git (often needed for dbt)
# RUN apt-get update && apt-get install -y git && apt-get clean --no-install-recommends
# USER airflow
# # Install the dependencies from your README
# RUN pip install dbt-postgres pandas psycopg2-binary

FROM apache/airflow:2.7.1
USER root
RUN apt-get update && apt-get install -y git 
USER airflow
# Ensure these match the requirements in your README
RUN pip install dbt-postgres pandas psycopg2-binary