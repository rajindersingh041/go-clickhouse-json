FROM python:3.14-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY flatten_service.py .

CMD ["python", "flatten_service.py"]
