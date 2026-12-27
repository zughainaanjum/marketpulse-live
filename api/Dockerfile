FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py .
ENV PYTHONUNBUFFERED=1
# the api listens on port 8000 (rest, /ws and /metrics)
EXPOSE 8000
# docker checks every 30 s that /metrics answers -> healthy / unhealthy
HEALTHCHECK CMD python -c "import urllib.request as u; u.urlopen('http://localhost:8000/metrics')"
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
