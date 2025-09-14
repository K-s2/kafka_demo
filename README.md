# kafka_demo
read my article, but if u want just run the application -

docker compose up -d

docker exec -it kafka-broker /bin/sh

cd /opt/kafka/bin/

bash kafka-topics.sh --create \
--topic demo-topic \
--bootstrap-server kafka:29092 \
--partitions 1 \
--replication-factor 1