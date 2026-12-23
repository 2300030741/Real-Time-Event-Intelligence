"""Initialize topics without reissuing create requests for an existing ready log."""
import os
import time
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

TOPICS = {'events.raw': 32, 'events.dlq': 32, 'events.dlq.commits': 1}


def initialize(bootstrap, timeout=900):
    client = AdminClient({'bootstrap.servers': bootstrap})
    deadline = time.monotonic() + timeout
    last = 'waiting for three registered brokers'
    while time.monotonic() < deadline:
        try:
            metadata = client.list_topics(timeout=15)
            if len(metadata.brokers) < 3:
                last = f'{len(metadata.brokers)}/3 brokers registered'
            else:
                missing = []
                ready = True
                for name, count in TOPICS.items():
                    topic = metadata.topics.get(name)
                    if topic is None or (topic.error and topic.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART):
                        config = {'min.insync.replicas': '2'}
                        if name == 'events.dlq.commits':
                            config.update({'cleanup.policy': 'compact', 'retention.ms': '-1'})
                        missing.append(NewTopic(name, num_partitions=count, replication_factor=3, config=config))
                        ready = False
                        continue
                    if topic.error:
                        raise KafkaException(topic.error)
                    if not topic.partitions:
                        ready = False
                        last = f'{name}: waiting for partition metadata'
                        continue
                    if len(topic.partitions) != count:
                        raise ValueError(f'{name}: expected {count} partitions, found {len(topic.partitions)}; existing topic was not changed')
                    if any(len(p.replicas) != 3 for p in topic.partitions.values()):
                        raise ValueError(f'{name}: expected replication factor 3; existing topic was not changed')
                    if any(p.leader < 0 or len(p.isrs) < 2 for p in topic.partitions.values()):
                        ready = False
                        last = f'{name}: waiting for a leader and two in-sync replicas'
                if ready:
                    print('Kafka topics ready: existing data preserved; 32/32/1 partitions, replication 3, writable quorum', flush=True)
                    return
                if missing:
                    print('Creating missing topics: ' + ', '.join(t.topic for t in missing), flush=True)
                    futures = client.create_topics(missing, operation_timeout=20, request_timeout=30)
                    for name, future in futures.items():
                        try:
                            future.result()
                        except KafkaException as exc:
                            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                                raise
                    last = 'waiting for topic metadata and replicas'
        except KafkaException as exc:
            error = exc.args[0]
            if error.code() in (KafkaError.TOPIC_AUTHORIZATION_FAILED, KafkaError.CLUSTER_AUTHORIZATION_FAILED):
                raise
            last = str(exc)
        print('Kafka topic initialization:', last, flush=True)
        time.sleep(3)
    raise TimeoutError(f'Kafka topic initialization timed out after {timeout}s: {last}')


if __name__ == '__main__':
    initialize(os.getenv('KAFKA_BOOTSTRAP', 'kafka:9092,kafka-2:9092,kafka-3:9092'))
