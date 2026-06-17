from src.common.config import load_config
from src.analytics.scoring import score_segment

CFG = load_config("config/poc.yaml").gold.scoring

def _feat(**over):
    base = dict(methane_count=0, methane_max_conc=0.0, leak_count=0,
                works_count=0, pipe_age_years=10, materiau="PE",
                classe_pression="basse")
    base.update(over)
    return base

def test_score_in_range_and_levels():
    low = score_segment(_feat(), CFG)
    assert 0 <= low["score_risque"] <= 100
    assert low["niveau"] == "faible"

def test_more_methane_increases_score():
    a = score_segment(_feat(methane_count=1, methane_max_conc=10), CFG)
    b = score_segment(_feat(methane_count=15, methane_max_conc=90), CFG)
    assert b["score_risque"] > a["score_risque"]
    assert b["sous_scores"]["methane"] > a["sous_scores"]["methane"]

def test_high_everything_is_eleve():
    hi = score_segment(_feat(methane_count=20, methane_max_conc=100, leak_count=5,
                             works_count=3, pipe_age_years=70, materiau="fonte",
                             classe_pression="haute"), CFG)
    assert hi["niveau"] == "eleve"

def test_subscores_present():
    s = score_segment(_feat(), CFG)
    assert set(s["sous_scores"]) == {"methane", "leaks", "works", "vulnerability"}
