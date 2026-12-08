FROM python:3.14-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /home/samson/PycharmProjects/ETL-NASA

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py get_api.py test_get_api.py uploading_to_aws_s3_bucket.py prefect.yaml ./

RUN addgroup --gid 1000 etlgroup \
    && adduser --uid 1000 --home /home/samson --ingroup etlgroup --disabled-password --gecos "" samson \
    && chown -R samson:etlgroup /home/samson /home/samson/PycharmProjects/ETL-NASA

USER samson

CMD ["pytest", "test_get_api.py"]


