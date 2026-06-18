# Énergir : POC de détection de fuites de méthane

*([English version](README.md))*

Preuve de concept Databricks qui transforme les données de relevés d'un renifleur de
méthane en couches ponctuelles géoréférencées, calcule un score de risque de fuite par
segment de conduite, et affiche le résultat sur une carte interactive.

C'est une tranche verticale mince réalisée sur des données synthétiques. Un générateur
produit des fichiers de relevé `.NGS` ainsi qu'un réseau de conduites, un historique de
fuites et des données de travaux terrain. Un pipeline médaillon (bronze, silver, gold) les
traite ensuite avec les fonctions géospatiales natives de Databricks, et une application
Databricks affiche le résultat.

> **Déploiement en ligne :** https://energic-methane-map-7405612117836809.9.azure.databricksapps.com
> (espace de travail `adb-7405612117836809`, catalogue `classic_stable_2cn624`, schéma `methane`)

---

## Ce que ça fait

1. **Générer** des données synthétiques et spatialement cohérentes pour la grande région de
   Montréal : un réseau de conduites (Lambert Québec, EPSG:6622), des fuites historiques
   (biaisées vers les conduites vieilles/en fonte), des travaux Info-RTU, et des sessions de
   collecte `.NGS` (zip + SQLite, imitant le renifleur Inspectra) où la concentration de
   méthane augmente près des fuites simulées.
2. **Ingérer** (`bronze`) les fichiers `.NGS` via `binaryFile` + `sqlite3` dans des tables Delta.
3. **Transformer** (`silver`) en couches ponctuelles géoréférencées (WGS84) : agréger les
   lectures consécutives prises au même emplacement en un seul point (min/max/moyenne/écart-type
   de la concentration), construire les points d'événements, enrichir avec les métadonnées du
   relevé, et reprojeter les couches de conduites.
4. **Analyser** (`gold`) :
   - **Fiabilité :** marquer les lectures prises lors d'événements invalidants (présence d'eau
     dans le circuit, test).
   - **Proximité :** la conduite la plus proche de chaque lecture fiable, dans le rayon de
     balayage du renifleur (~2,4 m).
   - **Score de risque** par segment de conduite, de 0 à 100, à partir d'une combinaison
     pondérée et transparente du signal de méthane, de l'historique de fuites, des travaux à
     proximité et de la vulnérabilité de la conduite (âge/matériau/classe de pression).
5. **Visualiser :** une application Databricks FastAPI + MapLibre avec des couches activables,
   des filtres, une légende de risque et des info-bulles au clic qui montrent le détail des
   sous-scores.

Tout le travail géospatial utilise les **fonctions `ST_*` natives de Databricks** (ni Sedona
ni Mosaic). Les algorithmes porteurs de risque (séquencement des lectures, fenêtres de
fiabilité, calcul du score, sérialisation GeoJSON) sont des modules Python purs testés
localement et réutilisés dans le pipeline via pandas distribué (`applyInPandas` /
`mapInPandas`). Les couches bronze/silver/gold forment un pipeline déclaratif Spark (SDP).

---

## Architecture

Les couches bronze/silver/gold forment un pipeline déclaratif Spark (SDP). Un job exécute
d'abord le générateur, puis le pipeline SDP, puis une petite vérification de corrélation.

```
tâche job [generate]  (Python pur)  ──>  fichiers .NGS dans un volume UC
                                         + bronze_pipes / bronze_leaks / bronze_works (Delta)
                                                │
pipeline SDP :
  bronze   binaryFile + sqlite3 (mapInPandas)  ──>  bronze_measures / events / informations
                                                │
  silver   ST_Point / ST_Transform / agrégation + attentes  ──>  silver_measure_points,
                                         silver_event_points, silver_pipes/leaks/works
                                                │
  gold     fiabilité + proximité ST_DWithin + score (applyInPandas)  ──>  gold_reliable_points,
                                         gold_points_pipe_proximity, gold_segment_risk
                                                │
tâche job [correlation_check]  ──>  vérifie la corrélation fuites↔risque
                                                │
[app]  FastAPI (OAuth du SP → entrepôt SQL) + React/MapLibre  ──>  carte interactive
```

Les couches SDP sont des vues matérialisées en `ST_*` natif. Les vérifications par ligne
(géométrie non nulle, tolérance de reprojection, plage du score) sont des attentes (« expectations »)
SDP; la seule vérification inter-tables (fuites vs risque) est la tâche job qui suit le pipeline.

Référentiels de coordonnées : lectures GPS en **WGS84 (EPSG:4326)**; conduites/fuites/travaux
en **Lambert Québec NAD83 CSRS (EPSG:6622)**. Les calculs de distance se font dans le CRS
métrique; la carte affiche en WGS84.

---

## Structure du dépôt

```
energic-poc/
├── databricks.yml              # ensemble DAB (sync.include livre le frontend compilé)
├── config/poc.yaml             # tous les paramètres ajustables (seuils, pondérations, bbox GRM)
├── requirements-dev.txt        # dépendances de dev/test locales
├── src/
│   ├── common/config.py        # chargeur de configuration (dataclasses)
│   ├── generator/              # données synthétiques : network, leaks, works, sessions, ngs_writer, main
│   ├── ingest/ngs_reader.py    # parseur .NGS pur (utilisé par la couche bronze SDP)
│   ├── transform/sessionization.py  # règle gaps-and-islands pure (reproduite par le SQL silver)
│   └── analytics/              # reliability, scoring (purs, utilisés par la couche gold SDP)
├── pipeline/transformations/   # pipeline SDP : bronze.py, silver.py, gold.py
├── scripts/check_correlation.py  # vérification fuites↔risque post-pipeline (tâche job)
├── resources/                  # définitions DAB : job, pipeline SDP et application
├── app/
│   ├── server/                 # FastAPI : geojson + queries (purs) + main
│   ├── client/                 # React + Vite + MapLibre (le frontend compilé)
│   ├── web/index.html          # frontend de repli sans compilation (MapLibre via CDN)
│   ├── app.yaml                # configuration de l'application Databricks
│   └── requirements.txt        # dépendances d'exécution de l'application
├── tests/                      # tests unitaires pytest (logique pure)
└── docs/superpowers/           # devis de conception + plan d'implémentation
```

---

## Développement local

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest -q          # 32 tests unitaires (generator, ingest, transform, analytics, app)
```

Les tests unitaires couvrent uniquement la logique pure; aucun Spark n'est requis. Le pipeline
`ST_*` est validé sur Databricks par la tâche `verify`.

---

## Déploiement et exécution sur Databricks

Prérequis : l'interface en ligne de commande Databricks, un schéma Unity Catalog + un volume
où écrire, et un entrepôt SQL pour l'application.

```bash
# 1. S'authentifier (le stockage de jeton en clair évite les soucis de trousseau du système)
DATABRICKS_AUTH_STORAGE=plaintext databricks auth login --profile <profil>
export DATABRICKS_AUTH_STORAGE=plaintext

# 2. Compiler le frontend (nécessite l'accès au registre npm)
cd app/client && npm install && npm run build && cd ../..

# 3. Déployer l'ensemble (tâche planifiée + application); fournir l'id de votre entrepôt SQL
databricks bundle deploy -t dev -p <profil> --var="warehouse_id=<id-entrepot>"

# 4. Exécuter le job : generate -> pipeline SDP (bronze/silver/gold) -> correlation_check
databricks bundle run methane_pipeline -t dev -p <profil>

# 5. Déployer l'application, puis accorder l'accès en lecture à son principal de service (une fois)
databricks bundle run methane_map -t dev -p <profil>
#   GRANT USE CATALOG ON CATALOG <catalogue> TO `<id-client-du-sp>`;
#   GRANT USE SCHEMA, SELECT ON SCHEMA <catalogue>.<schema> TO `<id-client-du-sp>`;
```

Le catalogue/schéma/volume cibles sont définis dans `config/poc.yaml` (le catalogue/schéma du
pipeline proviennent des variables `catalog`/`schema` du bundle, et l'application lit
`POC_CATALOG`/`POC_SCHEMA` depuis `app/app.yaml`). Le pipeline s'exécute sur du calcul
**serverless**.

Note ponctuelle : si une table ordinaire (non-SDP) existe déjà sous un nom appartenant au
pipeline (par exemple depuis une version impérative antérieure), SDP refuse de la reprendre.
Supprimez ces tables une fois (`DROP TABLE IF EXISTS <catalogue>.<schema>.bronze_measures`,
etc.) avant la première exécution. Les tables `bronze_pipes/leaks/works` du générateur restent
hors du pipeline.

### Notes sur le frontend

- La sortie de compilation React (`app/client/dist/`) est exclue de Git (`.gitignore`) mais
  forcée dans la synchronisation vers l'espace de travail via `sync.include` dans
  `databricks.yml`, de sorte que l'application la serve.
- Si `dist/` est absent, l'application bascule vers `app/web/index.html`, une page MapLibre
  sans compilation qui charge sa dépendance depuis un CDN. C'est utile lorsque l'accès au
  registre npm n'est pas disponible.
- Fond de carte : CARTO Positron (gratuit, sans clé d'API).

---

## Configuration (`config/poc.yaml`)

| Clé | Défaut | Rôle |
|-----|--------|------|
| `crs.display` / `crs.metric` | 4326 / 6622 | CRS d'affichage vs. métrique |
| `transform.meme_emplacement_m` | 0,5 | seuil de distance pour fusionner les lectures consécutives |
| `gold.rayon_sniffer_m` | 2,4 | rayon de balayage du renifleur; « dans le rayon » d'une conduite |
| `gold.scoring.weights` | méthane ,40 / fuites ,25 / travaux ,15 / vulnérabilité ,20 | pondération du score de risque |
| `generator.n_sessions` / `leak_rate` | 60 / 0,18 | volume et densité du signal des données synthétiques |

Pour rendre une démo plus parlante (le signal de méthane est volontairement clairsemé),
augmentez `n_sessions` et/ou `leak_rate`, puis relancez le pipeline.

---

## État

Entièrement déployé et vérifié de bout en bout sur `adb-7405612117836809` : le pipeline SDP
est au vert (177 segments, 31 fuites, 17 travaux, 60 fichiers NGS, 2 312 points de lecture
agrégés, les 12 flux complétés, vérification de corrélation réussie) et l'application sert la
carte interactive alimentée par les tables gold en direct.

Hors portée pour ce POC (itérations futures) : l'ingestion des vraies données depuis la
géodatabase d'entreprise SQL Server sur site, un modèle d'apprentissage automatique entraîné
pour la prédiction du risque, et Lakebase pour la latence de l'application.
