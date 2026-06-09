FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY etl_pipeline.py data_quality.py run_lab_tasks.py view_data.py ./

CMD ["python", "etl_pipeline.py"]
