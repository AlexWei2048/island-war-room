FROM python:3.12-slim
WORKDIR /app
COPY server.py roster.json index.html test_collector.py ./
RUN python -m unittest -v test_collector
COPY maps ./maps
ENV PORT=8080 DB_PATH=/data/warroom.sqlite
EXPOSE 8080
CMD ["python","server.py"]
