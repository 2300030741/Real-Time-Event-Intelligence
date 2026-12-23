"""Replay-safe Kafka DLQ: output and monotonic batch marker in one transaction.

Readers must use read_committed. Marker retention must outlive checkpoints.
One stable transactional producer fences an accidentally concurrent relay.
"""
import json
import time
import os
from pathlib import Path
from confluent_kafka import Producer, Consumer, TopicPartition, KafkaException


class TransactionalDLQ:
    def __init__(self, bootstrap, identity="paper-dlq-v2", eager=True):
        self.bootstrap = bootstrap
        self.identity = identity
        self.producer = Producer({"bootstrap.servers": bootstrap, "transactional.id": identity,
            "enable.idempotence": True, "acks": "all", "transaction.timeout.ms": 900000})
        self.initialized=False
        self.last_batch=-1
        if eager:self._initialize()

    def _initialize(self):
        if self.initialized:return
        deadline=time.monotonic()+600
        while True:
            try:
                self.producer.init_transactions(20)
                break
            except KafkaException as exc:
                if time.monotonic()>=deadline or not exc.args[0].retriable():raise
                time.sleep(1)
        self.last_batch=self._last_committed()
        self.initialized=True

    def _last_committed(self):
        consumer = Consumer({"bootstrap.servers": self.bootstrap, "group.id": self.identity + "-lookup",
            "enable.auto.commit": False, "isolation.level": "read_committed", "enable.partition.eof": True})
        last = -1
        try:
            partition = TopicPartition("events.dlq.commits", 0)
            deadline=time.monotonic()+120
            while True:
                try:
                    low, high = consumer.get_watermark_offsets(partition, timeout=15)
                    break
                except KafkaException:
                    if time.monotonic()>=deadline:raise
                    # Leader election and metadata propagation are transient.
                    try:consumer.list_topics('events.dlq.commits',timeout=10)
                    except KafkaException:pass
                    time.sleep(1)
            if low == high:
                return last
            consumer.assign([TopicPartition(partition.topic, 0, low)])
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    from confluent_kafka import KafkaError
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        return last
                    raise RuntimeError(message.error())
                if message.key() == self.identity.encode():
                    last = max(last, int(message.value()))
                if message.offset() >= high - 1:
                    return last
            raise TimeoutError("Cannot reconcile DLQ commit marker")
        finally:
            consumer.close()

    def write(self, batch, batch_id):
        self._initialize()
        if batch_id <= self.last_batch:
            return
        producer = self.producer
        errors = []
        def delivered(error, _):
            if error:
                errors.append(str(error))
        producer.begin_transaction()
        output_rows=0
        try:
            for row in batch.toLocalIterator():
                output_rows+=1
                item = row.asDict(recursive=True)
                key = f"{item['topic']}:{item['partition']}:{item['offset']}"
                value = json.dumps(item, default=str)
                while True:
                    try:
                        producer.produce("events.dlq", key=key, value=value, on_delivery=delivered)
                        break
                    except BufferError:
                        producer.poll(0.2)
                producer.poll(0)
            producer.produce("events.dlq.commits", partition=0, key=self.identity,
                             value=str(batch_id), on_delivery=delivered)
            producer.flush(120)
            if errors:
                raise RuntimeError(errors)
            producer.commit_transaction(120)
            self.last_batch = batch_id
            marker=os.getenv('FAIL_ONCE_AFTER_DLQ_COMMIT')
            if output_rows and marker and not Path(marker).exists():
                Path(marker).parent.mkdir(parents=True,exist_ok=True)
                Path(marker).touch()
                raise RuntimeError('Injected failure after DLQ transaction commit')
        except Exception:
            if self.last_batch<batch_id:
                producer.abort_transaction(120)
            raise
