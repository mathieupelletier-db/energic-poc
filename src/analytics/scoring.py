from __future__ import annotations


def _clamp01(x: float) -> float:
    return max(0.0, min(1.0, x))


def score_segment(features: dict, scoring_cfg: dict) -> dict:
    """Compute a transparent weighted risk score (0-100) for one pipe segment.
    features keys: methane_count, methane_max_conc, leak_count, works_count,
    pipe_age_years, materiau, classe_pression."""
    w = scoring_cfg["weights"]
    n = scoring_cfg["norms"]
    mat_risk = scoring_cfg["material_risk"]
    pres_risk = scoring_cfg["pressure_risk"]

    methane = _clamp01(0.5 * features["methane_count"] / n["methane_count"]
                       + 0.5 * features["methane_max_conc"] / n["methane_max_conc"])
    leaks = _clamp01(features["leak_count"] / n["leak_count"])
    works = _clamp01(features["works_count"] / n["works_count"])
    vulnerability = _clamp01(
        0.4 * features["pipe_age_years"] / n["pipe_age_years"]
        + 0.4 * mat_risk.get(features["materiau"], 0.3)
        + 0.2 * pres_risk.get(features["classe_pression"], 0.3))

    sub = {"methane": methane * 100, "leaks": leaks * 100,
           "works": works * 100, "vulnerability": vulnerability * 100}
    score = (w["methane"] * methane + w["leaks"] * leaks
             + w["works"] * works + w["vulnerability"] * vulnerability) * 100

    th = scoring_cfg["niveau_thresholds"]
    niveau = "faible" if score < th["moyen"] else ("moyen" if score < th["eleve"] else "eleve")
    return {"score_risque": round(score, 1),
            "sous_scores": {k: round(v, 1) for k, v in sub.items()},
            "niveau": niveau}
