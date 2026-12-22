FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 DATA_DIR=/data
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bot ./bot
COPY static ./static
RUN chmod -R a+rX /app/bot /app/static
EXPOSE 8091
CMD ["python", "-m", "bot.app"]
