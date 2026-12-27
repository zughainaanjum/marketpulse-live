# alpine version of python 3.12, because alpine already has cron (crond)
FROM python:3.12-alpine
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ingest.py entrypoint.sh ./
# fix windows line endings, otherwise the script won't run
RUN sed -i 's/\r$//' entrypoint.sh && chmod +x entrypoint.sh
ENV PYTHONUNBUFFERED=1
# no EXPOSE: the ingestor has no port, it pushes its numbers to the pushgateway
# docker checks every 30 s that cron is still running -> healthy / unhealthy
HEALTHCHECK CMD pgrep crond || exit 1
CMD ["./entrypoint.sh"]
