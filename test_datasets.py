from datetime import datetime, timezone
from app.datasets import visual_records, save_visuals
from app.contract import validate


def test_visual_data_variety_and_seed():
    end=datetime(2026,1,1,tzinfo=timezone.utc)
    rows=list(visual_records(2000,end=end))
    assert rows==list(visual_records(2000,end=end))
    parsed=[event for raw in rows if (event:=validate(raw)[0])]
    assert len(parsed)==1960
    assert len({event['event_id'] for event in parsed})==1930
    assert {event['event_type'] for event in parsed}=={'click','page_view','sensor','purchase'}
    assert len({event['event_ts'][:16] for event in parsed})>300


def test_compressed_dataset_manifest(tmp_path):
    result=save_visuals(tmp_path,1000)
    assert result['records']==1000
    assert result['invalid_records']==20
    assert (tmp_path/result['file']).exists()
