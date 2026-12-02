
# Big Data Project — Bike Sharing Demand

## 1. Auteurs

**OHNONA Ashley — YOUDARENE Fairouz**

## 2. Prérequis

Onyxia (`vscode-pyspark`, Git et S3 activés), Kubernetes, Python,
PySpark, Spark SQL, AWS CLI, DuckDB et Jupyter.
Configuration testée pour Silver/Gold : 2 vCPU, limite RAM de 2 000 Mi.
Dépendances Python : `requirements.txt`.

## 3. Dataset

- **Nom et source :** [Bike Sharing in Washington D.C. — Kaggle](https://www.kaggle.com/datasets/marklvl/bike-sharing-dataset)
- **Licence :** CC0.
- **Téléchargement :** 26/11/2026.
- **Taille :** 1,21 Mo (1 214 305 octets).
- **Fichiers :** `hour.csv` et `day.csv` (2011–2012).

## 4. Problématique

Comment la demande de vélos en libre-service à Washington D.C. varie-t-elle
selon les facteurs temporels et météorologiques, et quelles différences
observe-t-on entre les utilisateurs inscrits et occasionnels ?

## 5. Stockage S3

Buckets : `user-a-ohnona-ece` et `user-f-youdarene-ece`.

Racine dynamique : `s3://$KUBERNETES_NAMESPACE/bigdata_project/`

| Couche | Préfixe | Contenu |
|---|---|---|
| Bronze | `bronze/` | CSV bruts |
| Silver | `silver/` | Parquet Snappy (`hour/`, `day/`) |
| Gold | `gold/` | Sept datasets analytiques Parquet |

## 6. Reproduction du projet

Depuis le terminal Onyxia :

```bash
git clone https://github.com/ashley0801/bigdata_project.git
cd bigdata_project
python -m pip install -r requirements.txt
aws s3 ls "s3://$KUBERNETES_NAMESPACE/"
mkdir -p data/raw
```

Télécharger et extraire les deux CSV depuis Kaggle dans `data/raw/`
(données non versionnées), puis exécuter :

```bash
BASE="s3://$KUBERNETES_NAMESPACE/bigdata_project"
aws s3 cp data/raw/day.csv "$BASE/bronze/day.csv"
aws s3 cp data/raw/hour.csv "$BASE/bronze/hour.csv"

spark_run() {
    spark-submit --master 'local[2]' --driver-memory 512m \
        --conf spark.sql.shuffle.partitions=4 "$@"
}

spark_run src/config/test_s3_connection.py
spark_run src/data_clean/bronze_quality_checks.py
spark_run src/data_clean/silver_pipeline.py
spark_run src/gold/gold_pipeline.py
spark_run src/gold/gold_quality_checks.py

python src/validation/independent_verification.py
python src/benchmark/benchmark_csv_parquet.py
aws s3 ls "$BASE/" --recursive --human-readable --summarize
```

**Résultats attendus :** Silver (17 544 heures, 731 jours),
7 datasets Gold, 3 292 679 locations conservées et vérification
indépendante sans écart.

**Notebooks :** ouvrir dans VS Code, sélectionner le kernel Python
et exécuter toutes les cellules :

- `src/data_clean/bronze_data_exploration.ipynb`
- `src/analytics_dashboard_final.ipynb` (DuckDB, extensions `httpfs` et `aws`).

**Redémarrage :** en cas d'erreur S3, renouveler les identifiants
depuis Onyxia, actualiser les variables AWS et redémarrer les kernels.
En cas d'OOM, fermer les kernels inutilisés, consulter
`/sys/fs/cgroup/memory.events`.
Relancer les étapes successivement (Silver et Gold en mode `overwrite`).

**Preuves :** [`evidence/`](./evidence/) (captures 01 à 12) et
[rapport qualité Bronze](./quality/bronze_quality_report.json).
