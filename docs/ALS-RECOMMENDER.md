# VogueMind — Recommandation personnalisée avec ALS

## Objectif
Le module ALS complète le modèle de classification du réachat déjà présent.
- **Classification** : estime si un client achètera dans les 7 prochains jours.
- **ALS** : recommande des articles précis à partir des achats historiques.

## Fonctionnement
1. Lire les transactions historiques depuis HDFS.
2. Réserver les 7 derniers jours comme test temporel.
3. Convertir les identifiants clients et articles en indices entiers.
4. Agréger les achats par couple client–article.
5. Utiliser `log(1 + nombre_achats)` comme force du feedback implicite.
6. Entraîner `pyspark.ml.recommendation.ALS` avec `implicitPrefs=True`.
7. Générer les Top-K articles, retirer les articles déjà achetés et enrichir avec le catalogue.
8. Évaluer avec Precision@K et Recall@K sur la période de test.

## Exécution
Prérequis : Docker Desktop démarré, les services Compose lancés et le dataset placé dans `data/`.

```bash
docker compose up -d --build
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/voguemind/batch/load_history.py --start-date 2018-09-20 --weeks 12
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/voguemind/batch/load_reference.py
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/voguemind/batch/train_recommender.py --version v1 --top-k 10
```

Le modèle et les indexeurs sont stockés dans HDFS sous `/voguemind/models/`. Les résultats CSV sont exportés dans `results/recommendations_als/`.

## Tableau de bord
```bash
docker compose up -d --build dashboard
```
Ouvrir http://localhost:8501 puis sélectionner **5_Recommendations** dans la navigation Streamlit.

## Paramètres
```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/voguemind/batch/train_recommender.py --version v2 --top-k 15 --rank 30 --max-iter 15 --alpha 25
```

## Métriques
- **Precision@K** : proportion des K articles recommandés qui ont été achetés dans la période de test.
- **Recall@K** : proportion des articles achetés pendant le test retrouvés dans les K recommandations.

## Limites
- Cold start : nouveaux clients ou articles sans historique.
- ALS exploite les achats, pas directement les images, descriptions ou goûts déclarés.
- L'export du dashboard est limité à 10 000 clients par défaut.
- Les métriques dépendent de la fenêtre temporelle et doivent être recalculées à chaque entraînement.

## Architecture
`H&M CSV → Kafka / Spark → HDFS Parquet → Spark MLlib ALS → Top-K articles → Streamlit`

Le modèle de prédiction du réachat reste une fonctionnalité distincte et complémentaire.
