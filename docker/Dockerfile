FROM apache/airflow:2.7.1-python3.11

# Install Java as root user (required for spark-submit)
USER root
RUN apt-get update && \
    apt-get install -y default-jre-headless && \
    rm -rf /var/lib/apt/lists/*
USER airflow

# Copy the requirements.txt file into the container
COPY requirements.txt /requirements.txt

# Upgrade pip and install the required Python packages
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /requirements.txt
