FROM apache/airflow:3.4.0
# Python deps for the bronze dlt pipelines (versions as in the repo's requirements.txt where pinned)
RUN pip install --no-cache-dir \
    "dlt[postgres]==1.22.2" xmltodict "tenacity==9.1.4" "beautifulsoup4==4.13.4" "requests==2.32.5"
