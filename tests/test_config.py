from src.common.config import load_config

def test_load_config_reads_defaults():
    cfg = load_config("config/poc.yaml")
    assert cfg.catalog == "energic_poc"
    assert cfg.schema == "methane"
    assert cfg.crs.metric == 6622
    assert cfg.transform.meme_emplacement_m == 0.5
    assert cfg.gold.rayon_sniffer_m == 2.4
    assert cfg.generator.invalidating_bases == ["eau", "test"]

def test_config_table_helper():
    cfg = load_config("config/poc.yaml")
    assert cfg.table("bronze_measures") == "energic_poc.methane.bronze_measures"
