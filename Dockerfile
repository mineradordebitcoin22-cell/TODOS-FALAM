FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --chmod=0444 relay.py .
ENV HOST=0.0.0.0 PORT=8765
USER 65534
EXPOSE 8765
CMD ["python", "-B", "relay.py"]
