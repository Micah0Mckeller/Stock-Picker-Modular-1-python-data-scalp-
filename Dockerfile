FROM python:3.13-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV TZ=America/New_York

# Install required system packages
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    ca-certificates \
    tzdata \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

# Copy application
COPY stock_analysis/ ./stock_analysis/

# Create persistent-data mount locations
RUN mkdir -p \
    /app/stock_analysis/data \
    /app/stock_analysis/logs

# Start the scheduler
CMD ["python", "-m", "stock_analysis.automation.scheduler"]