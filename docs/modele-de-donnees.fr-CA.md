# Modèle de données, POC Méthane Énergir

Ce document décrit toutes les tables produites par le POC, organisées selon
l'architecture médaillon (bronze, silver, gold). Pour chaque table : son rôle,
son producteur, les données qu'elle contient et les cas d'usage qu'elle sert.

Toutes les tables vivent dans le catalogue et le schéma configurés dans
`config/poc.yaml` (par défaut `classic_stable_2cn624.methane`).

## Systèmes de coordonnées

Deux CRS sont utilisés partout dans le pipeline (voir `config/poc.yaml`) :

| Code | Nom | Usage |
|---|---|---|
| `4326` | WGS84 (degrés lon/lat) | Affichage cartographique, colonnes `geom` |
| `6622` | Lambert québécois NAD83 CSRS (mètres) | Calculs de distance et de proximité, colonnes `geom_proj` |

Règle générale : les colonnes `geom` servent à l'affichage (WGS84), les colonnes
`geom_proj` servent aux calculs métriques (`ST_Distance`, `ST_DWithin`).

## Vue d'ensemble des flux

```
Générateur (tâche de job)            Pipeline SDP (Bronze -> Silver -> Gold)
---------------------------          ---------------------------------------
bronze_pipes  ─────────────────────────────────────► silver_pipes ─┐
bronze_leaks  ─────────────────────────────────────► silver_leaks  │
bronze_works  ─────────────────────────────────────► silver_works  │
                                                                    ▼
fichiers .NGS ► bronze_measures ─────► silver_measure_points ► gold_reliable_base
                bronze_events   ─────► silver_event_points  ─┘        │
                bronze_informations ──┘                               ▼
                                                        gold_points_pipe_proximity
                                                                      │
                                              ┌───────────────────────┼───────────────────┐
                                              ▼                       ▼                   ▼
                                     gold_reliable_points     gold_segment_risk    (couches carte)
```

Deux producteurs alimentent la couche bronze :

- Le **générateur** (tâche `generate` du job) écrit directement `bronze_pipes`,
  `bronze_leaks`, `bronze_works` comme tables Delta gérées (données de type SIG,
  sans format de fichier brut à émuler). Il dépose aussi les fichiers `.NGS` dans
  le volume Unity Catalog.
- Le **pipeline SDP** ingère les fichiers `.NGS` et matérialise
  `bronze_measures`, `bronze_events`, `bronze_informations`.

---

## Couche bronze (données de réseau, générées)

Tables Delta gérées, écrites par `src/generator/main.py`. Elles représentent les
données de référence qui, en production, proviendraient des systèmes SIG et
d'actifs d'Énergir.

### `bronze_pipes`

- **Rôle** : réseau de conduites (segments), donnée de référence centrale.
- **Producteur** : générateur (`src/generator/network.py`).
- **Grain** : une ligne par segment de conduite.

| Colonne | Type | Description |
|---|---|---|
| `segment_id` | string | Identifiant du segment (`SEG-00001`) |
| `geom_wkt_4326` | string | Géométrie de la ligne en WKT, WGS84 |
| `geom_wkt_6622` | string | Géométrie de la ligne en WKT, Lambert métrique |
| `annee_installation` | int | Année d'installation de la conduite |
| `materiau` | string | `fonte`, `acier`, `PVC` ou `PE` |
| `classe_pression` | string | `haute`, `moyenne` ou `basse` |
| `diametre` | float | Diamètre nominal (mm) |

- **Cas d'usage** : base de la couche `silver_pipes`, calcul de proximité des
  lectures et des fuites, composante de vulnérabilité du score de risque.

### `bronze_leaks`

- **Rôle** : historique des fuites détectées sur le réseau.
- **Producteur** : générateur (`src/generator/leaks.py`). Les fuites sont biaisées
  vers les conduites vieilles et fragiles (matériau et âge).
- **Grain** : une ligne par fuite historique.

| Colonne | Type | Description |
|---|---|---|
| `leak_id` | string | Identifiant de la fuite (`LEAK-00001`) |
| `segment_id` | string | Segment de conduite associé |
| `geom_wkt_6622` | string | Point de la fuite, Lambert métrique |
| `geom_wkt_4326` | string | Point de la fuite, WGS84 |
| `date` | date | Date de la fuite (ISO 8601) |
| `type` | string | `corrosion`, `joint`, `fissure` ou `tiers` |
| `cause` | string | `corrosion` (fonte/acier) ou `mecanique` |

- **Cas d'usage** : couche `silver_leaks`, composante « fuites historiques » du
  score de risque (comptage des fuites à proximité d'un segment).

### `bronze_works`

- **Rôle** : historique des travaux (type Info-RTU) sur le réseau.
- **Producteur** : générateur (`src/generator/works.py`).
- **Grain** : une ligne par intervention de travaux.

| Colonne | Type | Description |
|---|---|---|
| `work_id` | string | Identifiant des travaux (`WORK-00001`) |
| `segment_id` | string | Segment de conduite associé |
| `geom_wkt_6622` | string | Point des travaux, Lambert métrique |
| `geom_wkt_4326` | string | Point des travaux, WGS84 |
| `date` | date | Date des travaux (ISO 8601) |
| `type` | string | `excavation`, `raccordement`, `remplacement` ou `inspection` |

- **Cas d'usage** : couche `silver_works`, composante « travaux » du score de risque.

---

## Couche bronze (relevés terrain, ingérés)

Vues matérialisées SDP, produites par `pipeline/transformations/bronze.py`. Chaque
fichier `.NGS` est une archive zip contenant une base SQLite (`MissionData.db`)
avec trois tables. La couche bronze extrait ces tables telles quelles et ajoute
`source_file` (le nom du fichier `.NGS`).

### `bronze_measures`

- **Rôle** : lectures brutes de méthane du capteur (table `Measures_inspectra`).
- **Producteur** : pipeline SDP, lecture binaire du volume UC puis parsage SQLite.
- **Grain** : une ligne par lecture individuelle (haute fréquence, 1 Hz).

| Colonne | Type | Description |
|---|---|---|
| `ID` | long | Identifiant séquentiel de la lecture dans le relevé |
| `Latitude_GPS` | double | Latitude GPS (WGS84) |
| `Longitude_GPS` | double | Longitude GPS (WGS84) |
| `Altitude_GPS` | double | Altitude GPS (m) |
| `RawConcentration` | double | Concentration de méthane mesurée (ppm) |
| `Timestamp` | string | Horodatage de la lecture (ISO 8601) |
| `source_file` | string | Nom du fichier `.NGS` d'origine |

- **Cas d'usage** : base de `silver_measure_points` (regroupement en relevés,
  agrégation, géoréférencement).

### `bronze_events`

- **Rôle** : événements marqués pendant le relevé (table `Events`).
- **Producteur** : pipeline SDP.
- **Grain** : une ligne par événement.

| Colonne | Type | Description |
|---|---|---|
| `event_type` | string | `start`, `stop`, `eau_start`/`eau_stop`, `test_start`/`test_stop` |
| `event_id` | long | Renvoie à l'`ID` de mesure concerné |
| `Latitude_GPS` | double | Latitude de l'événement (WGS84) |
| `Longitude_GPS` | double | Longitude de l'événement (WGS84) |
| `Timestamp` | string | Horodatage (ISO 8601) |
| `comment` | string | Commentaire libre (ex. `eau`, `test`) |
| `source_file` | string | Nom du fichier `.NGS` d'origine |

- **Cas d'usage** : couche `silver_event_points` (couche carte), et surtout
  détection des périodes invalidantes (`eau`, `test`) pour la fiabilité en gold.

### `bronze_informations`

- **Rôle** : métadonnées d'un relevé (table `Informations`), une ligne par fichier.
- **Producteur** : pipeline SDP.
- **Grain** : une ligne par fichier `.NGS`.

| Colonne | Type | Description |
|---|---|---|
| `operateur` | string | Opérateur ayant réalisé le relevé |
| `equipement` | string | Équipement utilisé (ex. `Inspectra-Laser`) |
| `version` | string | Version du logiciel de collecte |
| `date_collecte` | string | Date de collecte (ISO 8601) |
| `source_file` | string | Nom du fichier `.NGS` d'origine |

- **Cas d'usage** : enrichissement des points de mesure et d'événements
  (opérateur, équipement, date de collecte).

---

## Couche silver (géoréférencée)

Vues matérialisées SDP (`pipeline/transformations/silver.py`). Elle nettoie,
géoréférence (ST_*) et structure les données. Toutes les tables silver exposent
`geom` (WGS84) et, sauf pour les événements, `geom_proj` (métrique).

### `silver_measure_points`

- **Rôle** : lectures agrégées en « relevés » (runs) cartographiables.
- **Logique clé** : regroupement gaps-and-islands. Une nouvelle session commence
  sur un saut d'`ID` ou un déplacement de plus de `transform.meme_emplacement_m`
  (0,5 m). Chaque groupe est ensuite agrégé.
- **Grain** : une ligne par (`source_file`, `group_id`).

| Colonne | Type | Description |
|---|---|---|
| `source_file` | string | Fichier `.NGS` d'origine |
| `group_id` | long | Identifiant du relevé (run) dans le fichier |
| `id_debut` | long | `ID` de la première lecture du groupe |
| `id_fin` | long | `ID` de la dernière lecture du groupe |
| `n_lectures` | long | Nombre de lectures agrégées |
| `t_debut` | string | Horodatage de début |
| `t_fin` | string | Horodatage de fin |
| `conc_min` | double | Concentration minimale (ppm) |
| `conc_max` | double | Concentration maximale (ppm) |
| `conc_moy` | double | Concentration moyenne (ppm) |
| `conc_ecart_type` | double | Écart-type de la concentration |
| `altitude_moy` | double | Altitude moyenne (m) |
| `geom` | geometry | Centroïde du relevé (WGS84) |
| `geom_proj` | geometry | Centroïde du relevé (métrique) |
| `nom_releve` | string | Nom lisible du relevé (= `source_file`) |
| `operateur` | string | Opérateur (joint depuis informations) |
| `equipement` | string | Équipement (joint depuis informations) |
| `date_collecte` | string | Date de collecte (joint depuis informations) |

- **Attentes qualité (SDP)** : géométrie non nulle, concentration non nulle.
- **Cas d'usage** : base de la fiabilité et de la proximité en gold.

### `silver_event_points`

- **Rôle** : événements géoréférencés (points).
- **Grain** : une ligne par événement.

| Colonne | Type | Description |
|---|---|---|
| `event_type` | string | Type d'événement |
| `event_id` | long | `ID` de mesure concerné |
| `Latitude_GPS` | double | Latitude (WGS84) |
| `Longitude_GPS` | double | Longitude (WGS84) |
| `Timestamp` | string | Horodatage |
| `comment` | string | Commentaire (`eau`, `test`, ...) |
| `source_file` | string | Fichier `.NGS` d'origine |
| `nom_releve` | string | Nom lisible du relevé |
| `geom` | geometry | Point de l'événement (WGS84) |
| `operateur` | string | Opérateur |
| `equipement` | string | Équipement |
| `date_collecte` | string | Date de collecte |

- **Attentes qualité (SDP)** : géométrie non nulle.
- **Cas d'usage** : couche carte `events`, et source des événements invalidants
  (`eau`, `test`) pour le calcul de fiabilité en gold.

### `silver_pipes`

- **Rôle** : conduites reprojetées en WGS84 et métrique.
- **Grain** : une ligne par segment.

| Colonne | Type | Description |
|---|---|---|
| `segment_id` | string | Identifiant du segment |
| `geom_wkt_4326` | string | WKT WGS84 (source) |
| `geom_wkt_6622` | string | WKT métrique (source) |
| `annee_installation` | int | Année d'installation |
| `materiau` | string | Matériau |
| `classe_pression` | string | Classe de pression |
| `diametre` | float | Diamètre (mm) |
| `geom_proj` | geometry | Ligne en métrique |
| `geom` | geometry | Ligne en WGS84 |

- **Attentes qualité (SDP)** : géométrie non nulle, aller-retour de reprojection
  cohérent (< 1,0 m).
- **Cas d'usage** : couche carte `pipes` (via gold), proximité des lectures et des
  fuites, base du score de risque.

### `silver_leaks`

- **Rôle** : fuites reprojetées en WGS84 et métrique.
- **Grain** : une ligne par fuite.

| Colonne | Type | Description |
|---|---|---|
| `leak_id` | string | Identifiant de la fuite |
| `segment_id` | string | Segment associé |
| `geom_wkt_6622` | string | WKT métrique (source) |
| `geom_wkt_4326` | string | WKT WGS84 (source) |
| `date` | date | Date de la fuite |
| `type` | string | Type de fuite |
| `cause` | string | Cause |
| `geom_proj` | geometry | Point en métrique |
| `geom` | geometry | Point en WGS84 |

- **Cas d'usage** : couche carte `leaks`, comptage des fuites à proximité d'un
  segment pour le score de risque.

### `silver_works`

- **Rôle** : travaux reprojetés en WGS84 et métrique.
- **Grain** : une ligne par intervention.

| Colonne | Type | Description |
|---|---|---|
| `work_id` | string | Identifiant des travaux |
| `segment_id` | string | Segment associé |
| `geom_wkt_6622` | string | WKT métrique (source) |
| `geom_wkt_4326` | string | WKT WGS84 (source) |
| `date` | date | Date des travaux |
| `type` | string | Type de travaux |
| `geom_proj` | geometry | Point en métrique |
| `geom` | geometry | Point en WGS84 |

- **Cas d'usage** : couche carte `works`, comptage des travaux à proximité d'un
  segment pour le score de risque.

---

## Couche gold (analytique)

Vues matérialisées SDP (`pipeline/transformations/gold.py`). Elle applique la
logique métier : fiabilité des lectures, proximité des conduites et score de
risque par segment. La fiabilité et le score réutilisent des fonctions Python
pures et testées (`src/analytics/`).

### `gold_reliable_base` (intermédiaire)

- **Rôle** : points de mesure enrichis d'un indicateur de fiabilité, avant le
  calcul de proximité.
- **Logique clé** : une lecture est fiable si aucun événement invalidant
  (`eau`, `test`) ne recouvre sa plage d'`ID`.
- **Grain** : une ligne par (`source_file`, `group_id`).

| Colonne | Type | Description |
|---|---|---|
| (colonnes de `silver_measure_points`) | | Voir ci-dessus |
| `fiable` | boolean | Lecture fiable (aucun événement invalidant) |
| `raison_exclusion` | string | Motifs d'invalidation, séparés par des virgules (ou null) |

- **Cas d'usage** : intrant de `gold_points_pipe_proximity` et de
  `gold_reliable_points`. Non exposée directement à l'application.

### `gold_points_pipe_proximity` (intermédiaire)

- **Rôle** : associe chaque lecture fiable à la conduite la plus proche.
- **Logique clé** : jointure spatiale `ST_DWithin` dans un rayon de recherche
  (`gold.search_radius_m`, 50 m), puis conservation de la conduite la plus proche.
- **Grain** : une ligne par (`source_file`, `group_id`) fiable ayant une conduite
  à portée.

| Colonne | Type | Description |
|---|---|---|
| `source_file` | string | Fichier `.NGS` d'origine |
| `group_id` | long | Identifiant du relevé |
| `segment_id` | string | Conduite la plus proche |
| `distance_conduite_m` | double | Distance à la conduite (m) |
| `dans_rayon` | boolean | Vrai si dans le rayon du renifleur (`gold.rayon_sniffer_m`, 2,4 m) |
| `indicateur_proximite` | double | Indicateur 0..1, décroît avec la distance |

- **Cas d'usage** : intrant de `gold_reliable_points` et du comptage méthane par
  segment dans `gold_segment_risk`. Non exposée directement à l'application.

### `gold_reliable_points` (publiée)

- **Rôle** : points de mesure fiables avec indicateurs de proximité. C'est la
  table servie par la **couche `methane`** de l'application.
- **Grain** : une ligne par (`source_file`, `group_id`).

| Colonne | Type | Description |
|---|---|---|
| (colonnes de `gold_reliable_base`) | | Inclut `conc_moy`, `conc_min`, `conc_max`, `conc_ecart_type`, `n_lectures`, `fiable`, `nom_releve`, `geom`, ... |
| `segment_id` | string | Conduite la plus proche (ou null) |
| `distance_conduite_m` | double | Distance à la conduite (m) |
| `dans_rayon` | boolean | Dans le rayon du renifleur (défaut `false`) |
| `indicateur_proximite` | double | Indicateur de proximité 0..1 |

- **Attentes qualité (SDP)** : géométrie non nulle.
- **Filtres applicatifs** : `fiable`, `dans_rayon`.
- **Cas d'usage** : affichage des points de méthane sur la carte, filtrage des
  lectures fiables et de celles dans le rayon d'une conduite.

### `gold_segment_risk` (publiée)

- **Rôle** : score de risque par segment de conduite (0 à 100). C'est la table
  servie par la **couche `pipes`** de l'application.
- **Logique clé** : combine quatre composantes pondérées (voir `config/poc.yaml`,
  `gold.scoring`) : méthane 40 %, fuites 25 %, vulnérabilité 20 %, travaux 15 %.
  Le niveau est dérivé de seuils (`moyen` >= 33, `eleve` >= 66).
- **Grain** : une ligne par segment.

| Colonne | Type | Description |
|---|---|---|
| `segment_id` | string | Identifiant du segment |
| `materiau` | string | Matériau |
| `classe_pression` | string | Classe de pression |
| `annee_installation` | long | Année d'installation |
| `pipe_age_years` | long | Âge de la conduite (années) |
| `methane_count` | long | Nombre de lectures méthane dans le rayon du segment |
| `methane_max_conc` | double | Concentration méthane maximale à proximité (ppm) |
| `leak_count` | long | Nombre de fuites historiques à proximité |
| `works_count` | long | Nombre de travaux à proximité |
| `score_risque` | double | Score de risque composite (0 à 100) |
| `niveau` | string | `faible`, `moyen` ou `eleve` |
| `sub_methane` | double | Sous-score méthane |
| `sub_leaks` | double | Sous-score fuites |
| `sub_works` | double | Sous-score travaux |
| `sub_vulnerability` | double | Sous-score vulnérabilité (matériau, âge, pression) |
| `geom` | geometry | Ligne du segment (WGS84) |
| `geom_proj` | geometry | Ligne du segment (métrique) |

- **Attentes qualité (SDP)** : géométrie non nulle, `score_risque` entre 0 et 100.
- **Filtres applicatifs** : `score_min` (`score_risque >= ?`).
- **Cas d'usage** : priorisation des inspections, colorisation des conduites par
  niveau de risque, filtrage par score minimal.

---

## Tables exposées par l'application

L'application (`app/server/main.py`) expose cinq couches cartographiques. Chaque
couche n'accepte que les filtres correspondant aux colonnes réellement présentes
dans sa table.

| Couche (API) | Table | Filtres pris en charge |
|---|---|---|
| `pipes` | `gold_segment_risk` | `score_min` |
| `methane` | `gold_reliable_points` | `fiable`, `dans_rayon` |
| `events` | `silver_event_points` | aucun |
| `leaks` | `silver_leaks` | `date_min`, `date_max` |
| `works` | `silver_works` | `date_min`, `date_max` |

Chaque appel restreint aussi les résultats à l'emprise (bbox) de la carte via
`ST_Intersects`, et renvoie la géométrie sérialisée en GeoJSON.
