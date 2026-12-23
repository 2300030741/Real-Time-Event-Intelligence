"""Start processing only after replayable sources have a writable quorum."""
import time
from confluent_kafka.admin import AdminClient


def wait_for_topics(bootstrap,timeout=600):
    client=AdminClient({'bootstrap.servers':bootstrap})
    deadline=time.monotonic()+timeout
    names=('events.raw','events.dlq','events.dlq.commits')
    last='waiting for metadata'
    while time.monotonic()<deadline:
        try:
            metadata=client.list_topics(timeout=15)
            ready=True
            for name in names:
                topic=metadata.topics.get(name)
                if topic is None or topic.error or not topic.partitions:
                    ready=False;last=f'{name} is not initialized';break
                if any(part.leader<0 or len(part.isrs)<2 for part in topic.partitions.values()):
                    ready=False;last=f'{name} is waiting for two in-sync replicas';break
            if ready:return
        except Exception as exc:last=str(exc)
        print('Kafka readiness:',last,flush=True)
        time.sleep(2)
    raise TimeoutError('Kafka quorum unavailable: '+last)
