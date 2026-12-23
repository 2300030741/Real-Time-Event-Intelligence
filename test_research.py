from research.evaluate import model,quality,crashes


def test_model_saturation_and_scaling():
    low=model(10000,duration=60)
    high=model(150000,duration=60)
    assert low['stable']
    assert not high['stable']
    assert high['p95_seconds']>low['p95_seconds']
    assert model(50000,executors=16,duration=60)['p95_seconds']<model(50000,executors=4,duration=60)['p95_seconds']


def test_quality_reconciliation_and_watermarks():
    result=quality(10000)
    assert result['proposed']['silver_rows']+result['malformed']+result['duplicates']==10000
    assert result['proposed']['silent_loss']==0
    assert result['naive_baseline']['duplicate_rows']==result['duplicates']
    assert quality(10000,watermark=60)['proposed']['late_excluded_gold']>=quality(10000,watermark=1200)['proposed']['late_excluded_gold']


def test_all_crash_phases_and_plain_sink_ablation():
    result=crashes()
    assert sum(v['injections'] for v in result.values())==300
    assert all(v['atomic_batch_id_sink']=={'lost':0,'duplicated':0} for v in result.values())
    assert result['after_commit']['plain_append_sink']['duplicated']==200000
