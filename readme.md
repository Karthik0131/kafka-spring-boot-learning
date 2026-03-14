# documents

## Via Docker ##

docker compose -f .\docker-compose.yml up -d

Docker Commands - 

docker images
docker ps
docker exec -it kafka /bin/sh

# Kafka topic creations

kafka-topics.sh --create \
--bootstrap-server localhost:9092 \
--replication-factor 1 \
--partitions 1 \
--topic quickstart

-> Created topic quickstart.

# kafka-console-producer.sh --topic quickstart --bootstrap-server localhost:9092
>hello
>hi
>jkarthik
>harhsi
>sdfjlasj
>sljdhfljasj
>sndnlfhjasl
> 
#

## Open Source Kafka Startup in local ##

1. Start Zookeeper Server

   ```sh bin/zookeeper-server-start.sh config/zookeeper.properties```

2. Start Kafka Server / Broker

   ```sh bin/kafka-server-start.sh config/server.properties```

3. Create topic

   ```sh bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic NewTopic --partitions 3 --replication-factor 1```

4. list out all topic names

   ``` sh bin/kafka-topics.sh --bootstrap-server localhost:9092 --list ```

5. Describe topics

   ``` sh bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic NewTopic ```

6. Produce message

   ```sh bin/kafka-console-producer.sh --broker-list localhost:9092 --topic NewTopic```


7. consume message

   ```sh bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic NewTopic --from-beginning```



