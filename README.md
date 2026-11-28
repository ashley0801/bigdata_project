# Big Data Project — Bike Sharing Demand

## 1. Auteurs

- Ashley OHNONA
- Fairouz YOUDARENE 

## 2. Prérequis

- Environnement : Onyxia Datalab — VS Code PySpark
- Langage : Python
- Traitement des données : PySpark, Spark SQL
- Stockage des données : S3
- Gestion des versions : Git et GitHub
- Dépendances et outils complémentaires : 


## 3. Dataset

- **Nom :** Bike Sharing in Washington D.C. Dataset
- **Source :** https://www.kaggle.com/datasets/marklvl/bike-sharing-dataset
- **Licence :** CC0 — Domaine public
- **Date de téléchargement :** 26 novembre 2026
- **Taille totale :** environ 1,16 Mo 
- **Fichiers :** `hour.csv` et `day.csv`

Le dataset contient des données de location de vélos à Washington D.C., associées à des informations temporelles, météorologiques et saisonnières.

## 4. Problématique

Comment la demande de vélos en libre-service à Washington D.C. varie-t-elle selon les facteurs temporels et météorologiques, et quelles différences observe-t-on entre les utilisateurs inscrits et occasionnels ?

L'objectif est d'identifier les périodes de forte demande et d'analyser l'influence des conditions météorologiques sur le nombre de locations.

## 5. Chemins S3

- **Bucket :** 
- **Bronze :** 
- **Silver :** 
- **Gold :** 

## 6. Procédure de reproduction

### 6.1. Configuration de l'environnement

Lancer un service VS Code PySpark depuis le catalogue de services Onyxia, avec les configurations Git et S3 activées.

### 6.2. Clonage du repository

```bash
git clone https://github.com/ashley0801/bigdata_project.git
cd bigdata_project
```

### 6.3. Récupération du dataset

Télécharger le dataset depuis Kaggle et placer les fichiers
`day.csv` et `hour.csv` dans le dossier `data/raw/`.

```bash
mkdir -p data/raw
```
Après avoir importé les fichiers :

### 6.4. Ingestion des données — Bronze

```bash
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"
export BRONZE_PATH="s3://$LAB_BUCKET_NAME/bigdata_project/bronze"

aws s3 cp data/raw/day.csv "$BRONZE_PATH/day.csv"
aws s3 cp data/raw/hour.csv "$BRONZE_PATH/hour.csv"

aws s3 ls "$BRONZE_PATH/" --recursive --human-readable --summarize
```

#### Validation de la connexion Spark à S3

Le fichier `src/spark_session.py` centralise la configuration de Spark, l'authentification S3 et les chemins des couches Bronze, Silver et Gold.

Depuis la racine du projet, exécuter :

```bash
spark-submit --master "local[*]" src/test_connexion.py
```

Le programme vérifie l'accès aux données Bronze et le nombre d'observations :

- `hour.csv` : 17 379 observations.
- `day.csv` : 731 observations.

Preuve d'exécution : `evidence/02_connexion_spark_s3.png`.

### 6.5. Nettoyage et transformation — Silver

### 6.6. Agrégation et analyse — Gold

### Visualisation des données Gold

Ouvrir le notebook `src/notebooks/02_gold_visualization.ipynb` dans VS Code sur Onyxia.

Les données Gold sont interrogées directement sur S3 avec DuckDB et visualisées avec Matplotlib et Seaborn.

En cas d'erreur d'authentification S3 dans le notebook, vérifier les identifiants depuis le terminal :

```bash
aws s3 ls "s3://$KUBERNETES_NAMESPACE/bigdata_project/gold/"
```

Si le terminal accède à S3 mais pas le notebook, démarrer un serveur Jupyter depuis le terminal :

```bash
python -m jupyter_server --no-browser --ip=127.0.0.1 --port=8888
```

Dans VS Code, sélectionner **Select Another Kernel → Existing Jupyter Server**, renseigner l'URL générée, sélectionner le kernel Python et exécuter toutes les cellules.

Les identifiants S3 et le token Jupyter ne doivent jamais être enregistrés dans le dépôt GitHub.


### 6.7. Redémarrage et réexécution du pipeline


