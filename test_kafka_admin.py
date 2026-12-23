from types import SimpleNamespace
import app.kafka_admin as module


def metadata(replicas):
    partition=SimpleNamespace(leader=1,isrs=list(range(replicas)))
    topic=SimpleNamespace(error=None,partitions={0:partition})
    return SimpleNamespace(topics={name:topic for name in ['events.raw','events.dlq','events.dlq.commits']})


def test_start_requires_writable_quorum(monkeypatch):
    calls=[]
    class Admin:
        def __init__(self,*_):pass
        def list_topics(self,**_):
            calls.append(1)
            return metadata(1 if len(calls)==1 else 3)
    monkeypatch.setattr(module,'AdminClient',Admin)
    monkeypatch.setattr(module.time,'sleep',lambda _:None)
    module.wait_for_topics('broker',timeout=1)
    assert len(calls)==2


def test_already_ready_quorum_returns_without_retry(monkeypatch):
    class Admin:
        def __init__(self,*_):pass
        def list_topics(self,**_):return metadata(2)
    monkeypatch.setattr(module,'AdminClient',Admin)
    module.wait_for_topics('broker',timeout=1)
