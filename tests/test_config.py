import json
from pathlib import Path


def test_example_config_is_valid_json():
    config_path = Path("config/comparison_config.example.json")
    config = json.loads(config_path.read_text())
    assert "join_key" in config
    assert "compare_fields" in config
    assert config["join_key"] == ["case_num", "sup_ref", "dob"]


def test_target_sample_is_jsonl():
    sample_path = Path("examples/input/target_docdb.jsonl")
    lines = [line for line in sample_path.read_text().splitlines() if line.strip()]
    assert len(lines) >= 2
    assert all(json.loads(line) for line in lines)
