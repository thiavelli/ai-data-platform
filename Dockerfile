FROM python:3.11-slim

# Java needed for PySpark
RUN apt-get update && apt-get install -y --no-install-recommends \
    default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /opt/ai-data-platform

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["bash"]
