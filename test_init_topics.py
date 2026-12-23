from types import SimpleNamespace
from concurrent.futures import Future
import pytest
from confluent_kafka import KafkaException, KafkaError
from scripts import init_topics as module


def metadata(isrs=3):
    partition = SimpleNamespace(leader=1, replicas=[1, 2, 3], isrs=list(range(isrs)))
    return SimpleNamespace(brokers={1: 1, 2: 2, 3: 3}, topics={
        name: SimpleNamespace(error=None, partitions={i: partition for i in range(count)})
        for name, count in module.TOPICS.items()})


def test_existing_topics_skip_create(monkeypatch):
    class Admin:
        def __init__(self, *_): pass
        def list_topics(self, **_): return metadata()
        def create_topics(self, *_a, **_k): pytest.fail('Existing topics must not trigger create RPC')
    monkeypatch.setattr(module, 'AdminClient', Admin)
    module.initialize('broker', timeout=1)


def test_missing_topics_retry_timeout_and_wait_for_isr(monkeypatch):
    calls = []; created = []
    class Admin:
        def __init__(self, *_): pass
        def list_topics(self, **_):
            calls.append(1)
            if len(calls) <= 2: return SimpleNamespace(brokers={1: 1, 2: 2, 3: 3}, topics={})
            result = metadata(1 if len(calls) <= 4 else 2)
            if len(calls) == 3: result.topics['events.raw'].partitions = {}
            return result
        def create_topics(self, topics, **_):
            created.append(topics)
            if len(created) == 1: raise KafkaException(KafkaError(KafkaError._TIMED_OUT))
            result = {}
            for topic in topics:
                f = Future(); f.set_result(None); result[topic.topic] = f
            return result
    monkeypatch.setattr(module, 'AdminClient', Admin)
    monkeypatch.setattr(module.time, 'sleep', lambda _: None)
    module.initialize('broker', timeout=1)
    assert len(created) == 2 and len(calls) == 5
    assert {t.topic: t.num_partitions for t in created[-1]} == module.TOPICS
    assert all(t.replication_factor == 3 for t in created[-1])
    marker = next(t for t in created[-1] if t.topic == 'events.dlq.commits')
    assert marker.config == {'min.insync.replicas': '2', 'cleanup.policy': 'compact', 'retention.ms': '-1'}


def test_incompatible_existing_topic_fails_without_mutating(monkeypatch):
    class Admin:
        def __init__(self, *_): pass
        def list_topics(self, **_):
            result = metadata(); result.topics['events.raw'].partitions = {0: result.topics['events.raw'].partitions[0]}; return result
    monkeypatch.setattr(module, 'AdminClient', Admin)
    with pytest.raises(ValueError, match='existing topic was not changed'):
        module.initialize('broker', timeout=1)


def test_concurrent_creation_race_is_safe(monkeypatch):
    calls = []
    class Admin:
        def __init__(self, *_): pass
        def list_topics(self, **_):
            calls.append(1)
            return SimpleNamespace(brokers={1: 1, 2: 2, 3: 3}, topics={}) if len(calls) == 1 else metadata()
        def create_topics(self, topics, **_):
            result = {}
            for t in topics:
                f = Future(); f.set_exception(KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS))); result[t.topic] = f
            return result
    monkeypatch.setattr(module, 'AdminClient', Admin)
    monkeypatch.setattr(module.time, 'sleep', lambda _: None)
    module.initialize('broker', timeout=1)
    assert len(calls) == 2
