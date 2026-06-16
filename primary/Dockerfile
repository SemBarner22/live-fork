FROM postgres:17
COPY init-replication.sh /docker-entrypoint-initdb.d/10-init-replication.sh
RUN chmod +x /docker-entrypoint-initdb.d/10-init-replication.sh
