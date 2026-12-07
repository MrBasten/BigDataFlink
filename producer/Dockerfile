FROM python:3.12-slim AS producer
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.11.1
COPY csv_sales.py publish.py ./
CMD ["python", "-u", "publish.py"]

FROM producer AS verify
RUN pip install --no-cache-dir "psycopg[binary]==3.2.9"
CMD ["python", "-u", "verify.py"]
