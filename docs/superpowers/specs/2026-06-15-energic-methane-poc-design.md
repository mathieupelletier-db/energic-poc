# POC — Traitement et analyse des données de lectures de méthane (Énergir)

**Date :** 2026-06-15
**Statut :** Design approuvé
**Portée :** Tranche verticale mince, bout-en-bout, sur données synthétiques

---

## 1. Contexte et objectif

Énergir collecte des lectures de concentration de méthane le long de son réseau gazier à
l'aide d'un sniffer (équipement Inspectra). Les données brutes sont des fichiers `.NGS`
(conteneurs zip propriétaires contenant une base SQLite `MissionData.db`). L'objectif métier
est de transformer ces lectures en couches géospatiales exploitables, d'en évaluer la qualité,
de les croiser avec le réseau de conduites, et de produire un **score de risque de fuite par
segment de conduite**.

Ce document conçoit un **POC en tranche verticale mince** : un fil conducteur complet qui touche
les cinq étapes du traitement de façon minimale mais réelle, afin de prouver que toute la chaîne
tient sur Databricks. Le POC est bâti sur des **données synthétiques réalistes** (les vraies
données ne sont pas encore disponibles), spatialement cohérentes pour que les analyses
géospatiales et le scoring soient crédibles.

### Décisions de cadrage

| Décision | Choix |
|----------|-------|
| Portée POC | Tranche verticale mince bout-en-bout (les 5 étapes, minimales) |
| Source de données | Synthétique réaliste, générée par le POC |
| Livrable final | Databricks App interactive avec carte |
| Environnement | Workspace existant (Unity Catalog + serverless) |
| Moteur géospatial | Fonctions natives Databricks `ST_*` + H3 |
| Étendue spatiale | Grande région de Montréal (GRM) |
| Couches Énergir | Écrites directement en Delta par le générateur |
| Orchestration | Databricks Asset Bundle (DAB) + Job Lakeflow |

### Hors périmètre (itérations futures)

- Modèle ML entraîné pour la prédiction (le POC utilise un scoring heuristique transparent).
- Ingestion à l'échelle des ~8000 fichiers réels (l'approche est conçue pour s'y transposer).
- Connexion réelle à la SQL Server Enterprise Geodatabase on-prem.
- Optimisation Lakebase pour la latence de l'App.
- Réimport des couches dans ArcGIS / format Esri.

---

## 2. Architecture globale

Architecture médaillon (bronze / silver / gold) en natif Databricks, plus une Databricks App
pour la visualisation cartographique. Le tout orchestré par un Job Lakeflow versionné dans un DAB.

```
[0] Générateur synthétique (Python)
      │  dépose ~50-100 fichiers .NGS dans un UC Volume
      │  + génère conduites / fuites / travaux (Lambert QC, EPSG:6622) en Delta
      ▼
[1] BRONZE — Ingestion
      binaryFile lit .NGS → sqlite3 dézippe + lit les 3 tables (mapInPandas)
      → bronze_measures, bronze_events, bronze_informations (+ source_file)
      (bronze_pipes, bronze_leaks, bronze_works écrites par le générateur)
      ▼
[2] SILVER — Couches ponctuelles géoréférencées (WGS84)
      ST_Point(lon,lat) SRID 4326 ; agrégation lectures consécutives au
      même emplacement → min/max/moy/écart-type ; points Events ;
      enrichissement (nom NGS + Informations) ; conduites reprojetées 6622→4326
      ▼
[3] GOLD — Qualité + géospatial + risque
      fiabilité (croisement points × événements particuliers) ;
      proximité conduites (ST_DWithin en mètres, seuil ~2,4 m) ;
      score de risque par segment (méthane + fuites + travaux + attributs)
      ▼
[4] DATABRICKS APP — Carte interactive
      FastAPI (lit gold via SQL warehouse) + React + MapLibre
      couches superposées, popups explicables, filtres, légende
```

### Découpage en unités à responsabilité unique

Chaque unité a un objet clair, une interface bien définie, et est testable isolément.

- `generator/` — génération synthétique (pur Python, zéro dépendance Databricks).
- `ingest/` — bronze (binaryFile + sqlite3).
- `transform/` — silver (géoréférencement + agrégation).
- `analytics/` — gold (fiabilité, proximité, scoring) — logique pure testable.
- `app/` — Databricks App (backend FastAPI + frontend React/MapLibre).

### Référentiels de coordonnées (CRS)

- Lectures GPS du sniffer : **WGS84 (EPSG:4326)**.
- Conduites / fuites / travaux : **Lambert Québec NAD83 CSRS (EPSG:6622** — *à confirmer ;
  « Lambert MTQ » pourrait être une variante MTQ spécifique)*.
- Règle : les **calculs de distance** se font dans le CRS projeté (mètres) ; l'**affichage carte**
  se fait en WGS84. `ST_Transform` gère les conversions.

---

## 3. Génération de données synthétiques (`generator/`)

Pur Python (Polars + shapely + pyproj), sans dépendance Databricks. Les données doivent être
**spatialement cohérentes** : les pics de méthane tombent près de fuites simulées, les fuites
sont biaisées vers les conduites vieilles/fragiles, etc. — pour que le géospatial et le scoring
révèlent des patterns crédibles.

### 3a — Réseau de conduites (squelette spatial)

- ~200-500 segments (linear features) connectés en réseau, dans la GRM, en Lambert QC (6622).
- Attributs/segment : `année_installation` (1950-2020), `matériau` (acier, fonte, PE, PVC),
  `classe_pression`, `diamètre`, `segment_id`.
- L'âge et le matériau influencent la probabilité de fuite (p. ex. fonte ancienne = plus risqué).

### 3b — Fuites historiques (2000-2021)

- ~50-100 fuites positionnées **près de segments**, biais vers conduites vieilles/fonte.
- Attributs : `date`, `type`, `cause`, géométrie ponctuelle.

### 3c — Travaux Info-RTU (2017-2026)

- ~30-50 points/zones de travaux près de certaines conduites, avec `date` et `type`.

### 3d — Sessions de collecte → fichiers `.NGS`

Chaque session simule un sniffer longeant une portion du réseau :

- **Trajet GPS** : points consécutifs (WGS84) le long de conduites, ~1 point/seconde, avec léger
  bruit GPS.
- **`RawConcentration`** : bruit de fond (~2 ppm) + **pics gaussiens près des fuites simulées**
  (jusqu'à dizaines/centaines de ppm).
- **Lectures consécutives au même emplacement** : génération volontaire de séquences d'`ID` qui
  se suivent quasi au même point (sniffer immobile) → pour exercer l'agrégation.
- **Events** intercalés : `start`, `stop`, commentaires, et événements *particuliers*
  (`présence eau dans le circuit`, `test`) positionnés pour invalider certaines lectures.
- **Informations** : 1 ligne de métadonnées de session (opérateur, date, équipement, version).
- **Empaquetage** : création de `MissionData.db` (sqlite3) avec les tables `Measures_inspectra`,
  `Events`, `Informations`, puis zip en `<nom_relevé>.NGS`.

### Sorties du générateur

- `.NGS` → UC Volume (`/Volumes/<cat>/<schema>/raw_ngs/`).
- conduites / fuites / travaux → **tables Delta directes** (`bronze_pipes`, `bronze_leaks`,
  `bronze_works`), géométrie stockée en WKT/WKB en Lambert QC (6622).

### Configuration

Fichier de config paramétrant : nombre de sessions, taux de fuites, niveau de bruit, densité du
réseau, étendue GRM. Permet d'ajuster le réalisme.

---

## 4. Bronze — Ingestion des `.NGS` (`ingest/`)

Seule vraie étape ETL d'ingestion (les couches Énergir arrivent déjà en Delta).

### Lecture

- Source `binaryFile` sur le Volume → DataFrame (`path`, `content`, `modificationTime`).
- Pour chaque `.NGS` : dézippe `content` (`zipfile` sur `BytesIO`), ouvre `MissionData.db`
  (`sqlite3`), lit les 3 tables.

### Stratégie de traitement

- Extraction parallélisée via **`mapInPandas`** (Spark distribué) : reste valide tel quel quand on
  passera des ~50-100 fichiers du POC aux ~8000 réels.
- Chaque ligne extraite conserve `source_file` (= nom du relevé) pour l'enrichissement aval.

### Tables bronze produites (Delta, `<cat>.<schema>`)

- `bronze_measures` — colonnes de `Measures_inspectra` (dont `Latitude_GPS`, `Longitude_GPS`,
  `Altitude_GPS`, `RawConcentration`, `ID` séquentiel) + `source_file` + `ingested_at`.
- `bronze_events` — colonnes de `Events` (type, timestamp, commentaire, coords) + `source_file`.
- `bronze_informations` — colonnes de `Informations` (1 ligne/session) + `source_file`.
- `bronze_pipes`, `bronze_leaks`, `bronze_works` — écrites par le générateur.

### Robustesse et idempotence

- `.NGS` corrompu / `MissionData.db` absent / table manquante → loggé dans
  `bronze_ingest_errors`, sans faire échouer le lot.
- `source_file` comme clé d'idempotence (overwrite par fichier ou merge) → rejouable sans doublon.

---

## 5. Silver — Géoréférencement + agrégation (`transform/`)

### 5a — Géoréférencement des lectures

- `geom = ST_Point(Longitude_GPS, Latitude_GPS)` SRID 4326 ; conserve `Altitude_GPS` et tous les
  attributs (dont `RawConcentration`, `ID`).

### 5b — Agrégation « lectures consécutives au même emplacement » (gaps & islands)

Règle : dans une session (`source_file`), fusionner une suite de lectures dont **(a)** les `ID`
se suivent **et (b)** qui restent au même endroit, en un seul point.

1. Ordonner par `ID` dans la session.
2. Distance entre chaque lecture et la précédente (`LAG` + `ST_Distance` en CRS métrique).
3. **Nouveau groupe** dès que : l'`ID` saute (non consécutif) **OU** la distance dépasse
   `MEME_EMPLACEMENT_M` (**défaut 0,5 m**, paramétrable, bien sous les 2,4 m du sniffer).
4. `group_id` = somme cumulative des ruptures.
5. Agrégation par groupe : `conc_min/max/moy/écart-type`, `n_lectures`, `id_début/fin`,
   `t_début/fin`, **géométrie représentative = centroïde du groupe**.

→ `silver_measure_points` : 1 ligne/point agrégé.

### 5c — Points d'événements

→ `silver_event_points` : `ST_Point` par Event, type/timestamp/commentaire conservés.

### 5d — Enrichissement (les deux couches)

- Jointure sur `source_file` avec `bronze_informations` → métadonnées de session.
- Ajout explicite du **nom du relevé** (`source_file`).

### 5e — Reprojection des couches Énergir

- `silver_pipes` / `silver_leaks` / `silver_works` : géométrie reprojetée **6622 → 4326**
  (`ST_Transform`) pour l'affichage.
- Stockage des **deux** représentations : `geom` (4326, affichage) + `geom_proj` (6622, calculs
  métriques) → évite de retransformer à chaque jointure spatiale.

---

## 6. Gold — Fiabilité, proximité, score de risque (`analytics/`)

### 6a — Fiabilité des points (`gold_reliable_points`)

Croisement `silver_measure_points` × `silver_event_points` d'une même session.

- Liste paramétrable d'événements *invalidants* : `présence eau dans le circuit`, `test`, etc.
- Un point est **non fiable** s'il tombe dans une **fenêtre d'invalidation** déclenchée par un tel
  événement — définie par plage d'`ID`/temps (entre un événement de début et de fin), avec
  fallback sur une fenêtre temporelle si l'événement est ponctuel.
- Sortie : tous les points + `fiable` (booléen) + `raison_exclusion`.

### 6b — Proximité aux conduites (`gold_points_pipe_proximity`)

- Pour chaque point **fiable** : segment de conduite le plus proche via `ST_Distance` en CRS
  métrique (6622), jointure spatiale accélérée par `ST_DWithin`.
- Colonnes : `distance_conduite_m`, `segment_id`, `dans_rayon` (seuil `RAYON_SNIFFER_M`
  **défaut 2,4 m**, paramétrable), `indicateur_proximité` (score décroissant 1→0 sur 0→seuil).
- Points « trop loin » conservés et marqués (affichables/filtrables dans l'App).

### 6c — Score de risque par segment (`gold_segment_risk`)

Agrégation au **segment de conduite**, à partir des lectures **valides** (fiables ET dans le
rayon). Score composite **heuristique pondéré et transparent** (pas de ML pour le POC) ;
pondérations dans la config.

Composantes :
- **Signal méthane** : fréquence (nb de points), intensité (conc max/moyenne), proximité.
- **Historique de fuites** : nb de fuites passées à proximité + récence.
- **Travaux** : proximité/récence de travaux Info-RTU.
- **Attributs conduite** : âge, matériau, classe de pression (facteurs de vulnérabilité).

Sortie : `score_risque` normalisé 0-100 + **sous-scores** (transparence/explicabilité) +
`niveau` (faible / moyen / élevé).

Justification : la cohérence des données synthétiques (fuites biaisées vers fonte ancienne) fera
ressortir des patterns crédibles ; un modèle ML entraîné est une itération ultérieure.

---

## 7. Databricks App — Carte interactive (`app/`)

### Backend (FastAPI, Python)

- Lit les tables **gold** via le SQL warehouse (`databricks-sql-connector`) avec l'identité de
  l'App (service principal + grants UC).
- Endpoints GeoJSON par couche, avec `bbox` + filtres (filtrage côté serveur) :
  - `GET /api/pipes?bbox=…&risk_min=…` → conduites + `score_risque`, `niveau`, sous-scores.
  - `GET /api/methane?bbox=…&fiable=…&dans_rayon=…` → points agrégés (conc moy/min/max/écart-type).
  - `GET /api/events?bbox=…` → points d'événements.
  - `GET /api/leaks?bbox=…`, `GET /api/works?bbox=…`.
- Géométries servies en WGS84 (`geom` 4326 → GeoJSON via `ST_AsGeoJSON`).

### Frontend (React + MapLibre GL JS)

- **MapLibre GL JS** (open-source, sans token, rendu vectoriel) centré sur la GRM.
- Couches superposables (toggles + légende) :
  - Conduites colorées par `niveau` de risque (gradient faible→élevé).
  - Points méthane (fiables = pleins, non fiables = creux/gris ; taille ∝ concentration).
  - Fuites historiques ; travaux Info-RTU.
- **Popups** au clic : conduite → score + sous-scores (explicabilité) ; point méthane → stats de
  concentration + nom du relevé + fiabilité + distance à la conduite.
- **Filtres** : seuil de risque, fiabilité, dans/hors rayon, plage de dates.

### Déploiement & configuration

- `app.yaml` : commande de lancement, ressources (SQL warehouse), dépendances.
- Resource UC : grants `SELECT` sur le schéma gold au service principal de l'App.
- Variables d'env : warehouse ID, catalog/schema.

### Performance

Volumes modestes (échantillon) → requêtes directes au warehouse + filtrage par bbox suffisent.
Lakebase est une optimisation ultérieure si la latence devient un enjeu.

---

## 8. Tests, orchestration & structure du dépôt

### Stratégie de tests (TDD sur la logique pure)

La valeur est dans les algorithmes, pas dans Spark. La logique pure est isolée et testée avec des
jeux contrôlés :

- **Agrégation lectures consécutives** : IDs consécutifs même lieu → 1 point ; saut d'ID →
  rupture ; déplacement > seuil → rupture ; min/max/moy/écart-type vérifiés à la main.
- **Fiabilité** : point dans fenêtre `test`/`eau` → non fiable ; hors fenêtre → fiable.
- **Proximité** : distances connues vs seuil 2,4 m ; reprojection 6622↔4326 sur coordonnées
  connues (vérifiées contre une référence).
- **Scoring** : entrées contrôlées → sous-scores et score attendus ; monotonie (plus de
  fuites/méthane ⇒ score ≥).
- **Générateur** : `.NGS` produit relisible (zip valide, `MissionData.db` ouvrable, 3 tables) ;
  cohérence spatiale (pics près des fuites).
- **Intégration** : pipeline complet sur petit lot synthétique → tables gold non vides, comptes
  cohérents.
- **App** : tests d'endpoints (GeoJSON valide, filtres) + vérification visuelle de la carte.

### Orchestration

- **Databricks Asset Bundle (DAB)** versionne tout : scripts/notebooks, job, config, App.
- Job Lakeflow : `générer → bronze → silver → gold`. Paramètres (nb sessions, seuils,
  pondérations) exposés en haut.
- App déployée via le même bundle.

### Structure du dépôt

```
energic-poc/
├── databricks.yml            # DAB
├── config/                   # paramètres (seuils, pondérations, zone GRM)
├── src/
│   ├── generator/            # données synthétiques (pur Python, testable)
│   ├── ingest/               # bronze (binaryFile + sqlite3, mapInPandas)
│   ├── transform/            # silver (géoréf + agrégation)
│   └── analytics/            # gold (fiabilité, proximité, scoring) — logique pure
├── app/                      # Databricks App (FastAPI + React/MapLibre)
├── resources/                # job + app DAB definitions
├── tests/                    # tests unitaires + intégration
└── docs/superpowers/specs/   # ce document
```

---

## 9. Paramètres clés (config)

| Paramètre | Défaut | Rôle |
|-----------|--------|------|
| `MEME_EMPLACEMENT_M` | 0,5 m | Seuil de fusion des lectures consécutives au même endroit |
| `RAYON_SNIFFER_M` | 2,4 m | Rayon de balayage du sniffer ; seuil « dans le rayon » d'une conduite |
| `CRS_PROJETE` | EPSG:6622 | CRS métrique pour les calculs de distance (à confirmer) |
| `CRS_AFFICHAGE` | EPSG:4326 | CRS WGS84 pour la carte |
| `evenements_invalidants` | eau, test | Événements qui rendent les lectures non fiables |
| pondérations scoring | (config) | Poids des composantes du score de risque |
| nb sessions / taux fuites / bruit | (config) | Réalisme de la génération synthétique |

---

## 10. Critères de succès du POC

- Le pipeline complet s'exécute de bout en bout via le Job sur l'échantillon synthétique.
- Les couches gold sont produites : points fiables, proximité aux conduites, score de risque par
  segment.
- L'App affiche une carte de la GRM avec toutes les couches, popups explicables et filtres
  fonctionnels.
- Les patterns sont crédibles : les segments à score élevé coïncident avec les zones de pics de
  méthane / fuites historiques / conduites vieilles.
- Les algorithmes critiques (agrégation, fiabilité, proximité, scoring, reprojection) sont
  couverts par des tests unitaires verts.
