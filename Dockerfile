FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY horde_alarm/ horde_alarm/

USER 10001:10001
EXPOSE 8000
CMD ["uvicorn", "horde_alarm.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--no-access-log", "--ws", "websockets-sansio", "--ws-max-size", "4096", "--ws-max-queue", "8", "--timeout-graceful-shutdown", "10"]
