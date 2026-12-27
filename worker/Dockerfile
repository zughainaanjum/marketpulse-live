# same image is used for all 4 workers
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY cleaning.py worker.py crash.py ./
# worker.py shows its numbers for prometheus on this port (/metrics)
EXPOSE 8000
# docker checks every 30 s that /metrics answers -> healthy / unhealthy
HEALTHCHECK CMD python -c "import urllib.request as u; u.urlopen('http://localhost:8000/metrics')"
CMD ["python", "-u", "worker.py"]
