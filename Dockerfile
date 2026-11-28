FROM python:3.12-slim
WORKDIR /app
COPY server.py media.py roster.json index.html test_collector.py mayor-town-pages.json party-emblems.js ./
COPY maps ./maps
RUN python -m unittest -v test_collector
ENV PORT=8080 DB_PATH=/data/warroom.sqlite
EXPOSE 8080
CMD ["python","server.py"]
