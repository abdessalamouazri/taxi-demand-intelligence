FROM apache/superset:4.1.1
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
COPY init.sh /app/pythonpath_init/init.sh
USER superset
