import pytest
from confluent_kafka import KafkaError
import app.dlq as module


class Batch:
    def toLocalIterator(self):
        class Row:
            def asDict(self,recursive=True):
                return {'topic':'events.raw','partition':0,'offset':8,'raw':'bad','reason':'malformed_json'}
        return iter([Row()])


@pytest.fixture
def broker(monkeypatch):
    state={'marker':None,'output':[],'abort':0,'fail_commit':False,'identity':None,'retry_once':False,'initializations':0}
    class Producer:
        def __init__(self,config):
            state['identity']=config['transactional.id'];self.pending=[]
        def init_transactions(self,*_):state['initializations']+=1
        def begin_transaction(self):self.pending=[]
        def produce(self,topic,**record):self.pending.append((topic,record))
        def poll(self,*_):pass
        def flush(self,*_):return 0
        def commit_transaction(self,*_):
            if state['fail_commit']:
                state['fail_commit']=False
                raise RuntimeError('Injected broker commit failure')
            for topic,record in self.pending:
                if topic=='events.dlq':state['output'].append(record)
                else:state['marker']=record['value']
        def abort_transaction(self,*_):state['abort']+=1;self.pending=[]
    class Consumer:
        def __init__(self,config):
            assert config['isolation.level']=='read_committed';self.read=False
        def get_watermark_offsets(self,*_,**kwargs):
            if state['retry_once']:
                state['retry_once']=False
                raise module.KafkaException(KafkaError(KafkaError.NOT_LEADER_FOR_PARTITION))
            return (0,2 if state['marker'] is not None else 0)
        def list_topics(self,*_,**kwargs):return None
        def assign(self,*_):pass
        def poll(self,*_):
            seen=self.read;self.read=True
            class Error:
                def code(self):return KafkaError._PARTITION_EOF
            class Message:
                def error(self):return Error() if seen else None
                def key(self):return state['identity'].encode()
                def value(self):return state['marker'].encode()
                def offset(self):return 0
            return Message()
        def close(self):pass
    monkeypatch.setattr(module,'Producer',Producer)
    monkeypatch.setattr(module,'Consumer',Consumer)
    return state


def test_after_commit_failure_reconciles_marker_on_restart(broker,tmp_path,monkeypatch):
    monkeypatch.setenv('FAIL_ONCE_AFTER_DLQ_COMMIT',str(tmp_path/'crashed'))
    relay=module.TransactionalDLQ('broker')
    with pytest.raises(RuntimeError,match='after DLQ transaction commit'):
        relay.write(Batch(),7)
    restarted=module.TransactionalDLQ('broker')
    assert restarted.last_batch==7
    restarted.write(Batch(),7)
    assert len(broker['output'])==1
    assert broker['abort']==0


def test_uncommitted_failure_aborts_and_can_retry(broker,monkeypatch):
    monkeypatch.delenv('FAIL_ONCE_AFTER_DLQ_COMMIT',raising=False)
    relay=module.TransactionalDLQ('broker')
    broker['fail_commit']=True
    with pytest.raises(RuntimeError,match='broker commit failure'):relay.write(Batch(),0)
    assert not broker['output'] and broker['abort']==1
    relay.write(Batch(),0)
    assert len(broker['output'])==1


def test_transient_leader_error_refreshes_metadata(broker):
    broker['retry_once']=True
    relay=module.TransactionalDLQ('broker')
    assert relay.last_batch==-1
    assert not broker['retry_once']


def test_lazy_relay_does_not_block_stream_start(broker,monkeypatch):
    monkeypatch.delenv('FAIL_ONCE_AFTER_DLQ_COMMIT',raising=False)
    relay=module.TransactionalDLQ('broker',eager=False)
    assert broker['initializations']==0
    relay.write(Batch(),0)
    assert broker['initializations']==1 and len(broker['output'])==1
