# VogueMind

## Présentation
VogueMind est une plateforme Big Data d'analyse du comportement d'achat et de recommandation personnalisée de vêtements, construite autour du dataset H&M Personalized Fashion Recommendations.

Deux fonctionnalités ML distinctes sont disponibles :
- **Prédiction du réachat** : classification binaire pour estimer si un client actif achètera dans les 7 jours suivants.
- **Recommandation personnalisée ALS** : filtrage collaboratif avec feedback implicite pour proposer des articles précis à chaque client.

## Technologies
- Python, Pandas et Streamlit
- Apache Kafka
- Apache Spark 3.5 / Spark MLlib
- Hadoop HDFS
- PostgreSQL
- Docker Compose

## Architecture
`H&M CSV → Kafka → Spark Structured Streaming → HDFS / Parquet → Spark MLlib → PostgreSQL / CSV → Streamlit`

Le modèle ALS apprend les préférences latentes client–article à partir des achats historiques. Il génère un Top-K par client, retire les articles déjà achetés et est évalué sur une période temporelle gardée à part. Voir [docs/ALS-RECOMMENDER.md](docs/ALS-RECOMMENDER.md).

## Structure du projet
```text
batch/
  load_history.py
  load_reference.py
  features.py
  train_model.py             # classification réachat
  train_recommender.py       # nouveau recommender ALS
dashboard/
  app.py
  pages/
    5_Recommendations.py     # interface recommandations
docs/
  ALS-RECOMMENDER.md
infra/
ingestion/
streaming/
results/
```

## Installation et ouverture

1. Installer Docker Desktop et le démarrer.
2. Cloner le dépôt puis ouvrir le dossier dans VS Code :
   ```bash
   git clone https://github.com/SALMA103cdczemlc/VogueMind.git
   cd VogueMind
   git checkout feature/als-personalized-recommendations
   code .
   ```
3. Copier les fichiers CSV H&M dans le dossier local `data/` (les données ne sont pas versionnées sur GitHub). Il faut au minimum `transactions_train.csv` et `articles.csv`; `customers.csv` est facultatif. Pour les photos des recommandations, ajouter `hm_ecommerce_products_enriched.parquet`.
4. Pour afficher les photos des articles recommandés, placer `hm_ecommerce_products_enriched.parquet` dans `data/`. Le dashboard lit uniquement les colonnes `article_id` et `image_url`; le fichier est monté en lecture seule dans le conteneur Streamlit. Les images sont chargées depuis leurs URLs, sans télécharger le dossier complet `images/`.
4. Si les volumes HDFS externes ne sont pas présents sur la machine, les créer une seule fois :
   ```bash
   docker volume create infra_namenode_data
   docker volume create infra_datanode1_data
   docker volume create infra_datanode2_data
   ```
5. Démarrer les services :
   ```bash
   docker compose up -d --build
   docker compose ps
   ```
6. Charger l'historique et les métadonnées :
   ```bash
   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/voguemind/batch/load_history.py --start-date 2018-09-20 --weeks 12
   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/voguemind/batch/load_reference.py
   ```
7. Entraîner ALS et générer les recommandations :
   ```bash
   docker compose exec spark-master /opt/spark/bin/spark-submit /opt/voguemind/batch/train_recommender.py --version v1 --top-k 10
   ```
8. Reconstruire le dashboard pour intégrer la nouvelle page, si nécessaire :
   ```bash
   docker compose up -d --build dashboard
   ```
9. Ouvrir `http://localhost:8501`, puis choisir **5_Recommendations** dans le menu latéral.

## Interfaces locales
| Service | Adresse |
|---|---|
| VogueMind Streamlit | http://localhost:8501 |
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| HDFS NameNode | http://localhost:9870 |
| PostgreSQL | localhost:5433 |

## Autres modules existants
- Kafka → Spark → HDFS : `docs/SEMAINE2-SPARK.md`
- Modèle de prédiction du réachat : `docs/SEMAINE3-ML.md`
- Streaming et dashboard : `docs/SEMAINE4-TEMPS-REEL.md`
- Recommandations ALS : `docs/ALS-RECOMMENDER.md`

## Données
Source : H&M Personalized Fashion Recommendations. Les CSV ne sont pas inclus dans GitHub en raison de leur taille. Déposer les fichiers localement dans `data/`.

## Équipe
- Safae Benhaddou : exploration des données et ingestion Kafka.
- Salma Hilali : stockage HDFS.
- Nada Rian : traitement Spark et recommandations.
