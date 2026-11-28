# Big Data Project — Bike Sharing Demand

## 1. Auteurs

- Ashley OHNONA
- Fairouz YOUDARENE

## 2. Prérequis

- **Environnement :** Onyxia Datalab — VS Code PySpark
- **Infrastructure :** Kubernetes (hébergement du service Onyxia)
- **Langage :** Python
- **Traitement des données :** PySpark, Spark SQL
- **Stockage des données :** S3
- **Formats de données :** CSV, Parquet (compression Snappy)
- **Moteur de requêtes analytiques :** DuckDB
- **Analyse et visualisation :** Pandas, Matplotlib, Seaborn, Plotly
- **Notebooks :** Jupyter Notebook
- **Gestion des versions :** Git et GitHub
- **Outils complémentaires :** AWS CLI
- **Dépendances Python :** disponibles dans le fichier `requirements.txt`

## 3. Dataset

- **Nom :** Bike Sharing in Washington D.C. Dataset
- **Source :** https://www.kaggle.com/datasets/marklvl/bike-sharing-dataset
- **Licence :** CC0 — Domaine public
- **Date de téléchargement :** 26 novembre 2026
- **Période étudiée :** janvier 2011 à décembre 2012
- **Taille totale :** 1,21 Mo 
- **Fichiers :** `hour.csv` et `day.csv`

Le dataset contient des données de location de vélos en libre-service à Washington D.C., associées à des informations temporelles, météorologiques et saisonnières ainsi qu'au type d'utilisateur.

## 4. Problématique

Comment la demande de vélos en libre-service à Washington D.C. varie-t-elle selon les facteurs temporels et météorologiques, et quelles différences observe-t-on entre les utilisateurs inscrits et occasionnels ?

L'objectif est d'identifier les périodes de forte demande, d'étudier les relations entre les conditions météorologiques et le nombre de locations, et d'analyser les habitudes des différents types d'utilisateurs.

## 5. Chemins S3

Le projet repose sur une architecture Médaillon composée de trois couches : Bronze, Silver et Gold.

Le bucket S3 correspond au namespace Kubernetes de l'utilisateur Onyxia et est récupéré dynamiquement à partir de la variable d'environnement `KUBERNETES_NAMESPACE`.

- **Bucket :** `${KUBERNETES_NAMESPACE}`
- **Bronze :** `s3://${KUBERNETES_NAMESPACE}/bigdata_project/bronze/`
- **Silver :** `s3://${KUBERNETES_NAMESPACE}/bigdata_project/silver/`
- **Gold :** `s3://${KUBERNETES_NAMESPACE}/bigdata_project/gold/`

Les namespaces Kubernetes et les buckets S3 utilisés par les membres du binôme sont les suivants :

| Auteur | Namespace Kubernetes / Bucket S3 |
|---|---|
| Ashley OHNONA | `user-a-ohnona-ece` |
| Fairouz YOUDARENE | `user-f-youdarene-ece` |

Les chemins S3 sont définis dynamiquement afin de permettre à chaque utilisateur de reproduire le pipeline dans son propre environnement Onyxia, sans modifier le code source.

### Organisation du stockage S3

```text
bigdata_project/
├── bronze/
│   ├── hour.csv
│   └── day.csv
├── silver/
│   ├── hour/
│   └── day/
└── gold/
    ├── demand_by_hour/
    ├── demand_by_season/
    ├── demand_by_month/
    ├── demand_by_weather/
    ├── user_behavior/
    ├── weather_analysis/
    └── user_type_analysis/
```

La couche Bronze conserve les fichiers CSV bruts, la couche Silver contient les données nettoyées, standardisées et enrichies au format Parquet, et la couche Gold contient les datasets agrégés destinés à l'analyse et à la visualisation.

## 6. Procédure de reproduction

### 6.1. Configuration de l'environnement

Lancer un service VS Code PySpark depuis le catalogue de services Onyxia, avec les configurations Git et S3 activées.

Lors de la création du service VS Code PySpark, il est recommandé d'adapter les ressources allouées afin de garantir le bon déroulement des traitements Spark et de l'exécution des notebooks Jupyter.

Configuration recommandée :

| Ressource | Configuration |
|---|---|
| CPU | 2 à 4 vCPU |
| Mémoire RAM | 8 Gio |
| Stockage persistant | 10 Gio |
| Configuration Git | Activée |
| Configuration S3 | Activée |

Ces ressources doivent être adaptées aux quotas disponibles sur Onyxia.

Une allocation mémoire insuffisante peut provoquer l'interruption des traitements Spark (`Killed`) ou la perte de connexion entre Python et la JVM Spark (`Py4JNetworkError`).

Il est également recommandé de fermer les kernels Jupyter inutilisés et d'exécuter les pipelines Spark successivement afin de limiter la consommation simultanée de mémoire.

Une fois le service lancé, vérifier le namespace et l'accès au stockage S3 :

```bash
echo "$KUBERNETES_NAMESPACE"
aws s3 ls "s3://$KUBERNETES_NAMESPACE/"
```

Le fichier `src/config/spark_session.py` centralise la configuration de Spark, l'authentification S3 et les chemins des trois couches de l'architecture Médaillon.

Les identifiants S3 sont récupérés depuis les variables d'environnement Onyxia et ne sont pas enregistrés dans le dépôt GitHub.

### 6.2. Clonage du repository

```bash
git clone https://github.com/ashley0801/bigdata_project.git
cd bigdata_project
```

Installer les dépendances Python nécessaires :

```bash
python -m pip install -r requirements.txt
```

Toutes les commandes suivantes doivent être exécutées depuis la racine du projet.

### 6.3. Récupération du dataset

Télécharger le dataset depuis Kaggle, extraire l'archive et placer les fichiers `day.csv` et `hour.csv` dans le dossier `data/raw/`.

```bash
mkdir -p data/raw
```

Vérifier la présence des fichiers :

```bash
ls -lh data/raw/
```

Les données brutes ne sont pas versionnées dans GitHub. Le dossier `data/` est exclu du dépôt via le fichier `.gitignore`.

### 6.4. Ingestion et validation des données — Bronze

#### Ingestion des données brutes dans S3

```bash
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
export BRONZE_PATH="s3://$LAB_BUCKET_NAME/bigdata_project/bronze"

aws s3 cp data/raw/day.csv "$BRONZE_PATH/day.csv"
aws s3 cp data/raw/hour.csv "$BRONZE_PATH/hour.csv"

aws s3 ls "$BRONZE_PATH/" --recursive --human-readable --summarize
```

Les fichiers CSV sont stockés dans leur format d'origine, sans transformation.

#### Validation de la connexion Spark à S3

```bash
spark-submit --master "local[*]" src/config/test_s3_connection.py
```

Le programme vérifie l'accès aux données Bronze et le nombre d'observations :

- `hour.csv` : 17 379 observations.
- `day.csv` : 731 observations.

Preuve d'exécution : `evidence/02_connexion_spark_s3.png`.

#### Analyse exploratoire des données

Ouvrir le notebook suivant dans VS Code :

```text
src/data_clean/bronze_data_exploration.ipynb
```

Sélectionner un kernel Python et exécuter toutes les cellules.

Cette étape permet d'explorer la structure des datasets, les distributions des variables, les valeurs manquantes, les anomalies et les relations entre les différentes caractéristiques.

#### Contrôles qualité des données Bronze

```bash
spark-submit --master "local[*]" src/data_clean/bronze_quality_checks.py
```

Les schémas explicites des fichiers CSV sont définis dans `src/config/schemas.py`.

Les contrôles qualité portent notamment sur :

- La conformité des types de données.
- Les valeurs manquantes.
- Les doublons et l'unicité des identifiants.
- La validité des bornes numériques et catégorielles.
- La cohérence des variables temporelles.
- La cohérence des nombres de locations.
- Les créneaux horaires manquants.
- La cohérence entre les datasets horaires et journaliers.

Un rapport de qualité est généré automatiquement :

```text
quality/bronze_quality_report.json
```

Trois statuts sont possibles : `PASS`, `PASS_WITH_WARNINGS` et `FAIL`.

### 6.5. Nettoyage et transformation — Silver

Exécuter le pipeline de transformation Bronze vers Silver :

```bash
spark-submit --master "local[*]" src/data_clean/silver_pipeline.py
```

Le pipeline réalise les opérations suivantes :

- Lecture des données Bronze avec des schémas explicites.
- Exécution des contrôles qualité.
- Reconstruction des 165 créneaux horaires absents avec un nombre de locations nul, sous l'hypothèse de l'exhaustivité des comptages journaliers.
- Identification des heures reconstruites avec la colonne `is_imputed`.
- Traitement des anomalies d'humidité.
- Identification des valeurs de vent nulles au sens numérique (vitesse égale à zéro).
- Dénormalisation des variables météorologiques.
- Enrichissement des variables temporelles et catégorielles.
- Standardisation des noms et des types des colonnes.
- Validation de la qualité et de la cohérence des données transformées.
- Écriture des datasets Silver au format Parquet avec compression Snappy.
- Relecture et validation des fichiers Parquet enregistrés.

La couche Silver contient deux datasets :

| Dataset | Observations attendues |
|---|---:|
| `hour` | 17 544 |
| `day` | 731 |

Vérifier le stockage des données transformées :

```bash
aws s3 ls "s3://$KUBERNETES_NAMESPACE/bigdata_project/silver/" --recursive --human-readable --summarize
```

Le pipeline utilise le mode `overwrite`, permettant de remplacer les données Silver lors d'une nouvelle exécution.

### 6.6. Agrégation, analyse et visualisation — Gold

#### Génération des datasets analytiques

Exécuter le pipeline Silver vers Gold :

```bash
spark-submit --master "local[*]" src/gold/gold_pipeline.py
```

Le pipeline lit les deux datasets Parquet Silver et crée les vues temporaires Spark SQL `bike_hour` et `bike_day`.

Les requêtes analytiques sont organisées dans le dossier `src/gold/queries/`.

Sept datasets Gold sont générés :

| Dataset Gold | Source Silver | Objectif |
|---|---|---|
| `demand_by_hour` | Hour | Identifier les heures de forte demande. |
| `demand_by_season` | Day | Comparer la demande selon les saisons. |
| `demand_by_month` | Day | Analyser l'évolution mensuelle et annuelle. |
| `demand_by_weather` | Day | Comparer la demande selon les catégories météorologiques. |
| `user_behavior` | Hour | Étudier les habitudes selon les heures et les types de journées. |
| `weather_analysis` | Hour | Analyser les relations entre la demande, la température, l'humidité et le vent. |
| `user_type_analysis` | Hour | Comparer les locations des utilisateurs inscrits et occasionnels. |

Les traitements mobilisent différentes fonctionnalités Spark SQL : agrégations, statistiques descriptives, expressions de table communes (CTE), fonctions de fenêtrage, classements et calculs de taux d'évolution.

Les résultats sont enregistrés dans S3 au format Parquet avec compression Snappy et en mode `overwrite`.

Vérifier le stockage des datasets Gold :

```bash
aws s3 ls "s3://$KUBERNETES_NAMESPACE/bigdata_project/gold/" --recursive --human-readable --summarize
```

#### Validation de la qualité des datasets Gold

```bash
spark-submit --master "local[*]" src/gold/gold_quality_checks.py
```

Les contrôles permettent notamment de vérifier :

- La présence des datasets attendus.
- L'unicité des clés d'agrégation.
- La conservation du nombre d'observations et de locations selon le périmètre de chaque analyse.
- L'exactitude des moyennes et des statistiques descriptives.
- La cohérence des classements.
- La conservation des locations des utilisateurs inscrits et occasionnels.
- L'exactitude des pourcentages et des taux d'évolution mensuels et annuels.

#### Analyse et visualisation des données Gold

Ouvrir le notebook suivant dans VS Code :

```text
src/analytics_dashboard_final.ipynb
```

Sélectionner un kernel Python et exécuter toutes les cellules.

Les datasets Gold sont interrogés directement sur S3 avec DuckDB, puis exploités avec Pandas, Matplotlib et Seaborn afin de produire des visualisations et d'interpréter les résultats.

Cette étape permet de répondre à la problématique du projet à travers des tableaux de bord et des analyses statistiques.


#### Gestion des erreurs d'authentification S3

En cas d'erreur `403 Forbidden` ou `InvalidAccessKeyId`, vérifier l'accès au bucket :

```bash
aws s3 ls "s3://$KUBERNETES_NAMESPACE/bigdata_project/"
```

Si les identifiants temporaires ont expiré, renouveler les identifiants S3 depuis Onyxia avant de relancer les traitements.

Si le terminal accède à S3 mais pas le notebook, redémarrer le kernel ou démarrer un serveur Jupyter depuis le terminal :

```bash
python -m jupyter_server --no-browser --ip=127.0.0.1 --port=8888
```

Dans VS Code, sélectionner **Select Another Kernel → Existing Jupyter Server**, renseigner l'URL générée et sélectionner le kernel Python.

#### Gestion des ressources mémoire

En cas d'interruption d'un traitement Spark avec le message `Killed`, vérifier les ressources mémoire du conteneur :

```bash
cat /sys/fs/cgroup/memory.max
cat /sys/fs/cgroup/memory.current
cat /sys/fs/cgroup/memory.events
```

Arrêter les kernels Jupyter inutilisés et éviter d'exécuter plusieurs pipelines Spark simultanément. Si nécessaire, augmenter les ressources mémoire du service Onyxia.

#### preuves d'exécution

Les captures d'écran des différentes étapes d'exécution sont disponibles dans le dossier `evidence/`. Elles permettent de documenter les traitements réalisés sur Onyxia, leur date d'exécution et les résultats obtenus.