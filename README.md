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

À quelles heures et dans quelles conditions météorologiques la demande de vélos est-elle la plus forte à Washington D.C. ?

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

Télécharger le dataset depuis Kaggle, extraire l'archive et récupérer les fichiers `hour.csv` et `day.csv`.

### 6.4. Installation des dépendances



### 6.5. Ingestion des données — Bronze



### 6.6. Nettoyage et transformation — Silver



### 6.7. Agrégation et analyse — Gold



### 6.8. Redémarrage et réexécution du pipeline


