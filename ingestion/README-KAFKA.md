# VogueMind — Pipeline d'ingestion Apache Kafka

## 1. Objectif du module
Ce module permet de mettre en place un pipeline d’ingestion de données en temps réel à l’aide d’Apache Kafka.

Il a pour rôle de :

Lire les transactions depuis le fichier transactions_train.csv.

Transformer chaque transaction en événement au format JSON.

Envoyer les événements vers un topic Kafka nommé fashion-transactions.

Permettre aux consommateurs de récupérer les événements publiés.

**Responsable :** Safae Benhaddou — Ingestion des données.

## 2. Technologies utilisées

- Apache Kafka 4.0.0
- Docker et Docker Compose
- Python 3.11
- pandas 2.2.3
- kafka-python 3.0.11

## 3. Architecture du pipeline

```text
Dataset H&M
    |
    v
transactions_train.csv
    |
    v
producer.py (Python)
    |
    v
Apache Kafka
Topic : fashion-transactions
    |
    v
Consumers

```

Le Producer lit les transactions du fichier CSV, les transforme en événements JSON, puis les publie dans Kafka.

Les Consumers peuvent ensuite lire les messages depuis le topic.

## 4. Organisation des fichiers

```text
VogueMind/
├── data/
│   └── transactions_train.csv
├── infra/
│   └── kafka-compose.yml
└── ingestion/
    ├── producer.py
    ├── consumer.py
    ├── requirements.txt
    └── README-KAFKA.md
```
### Description des principaux fichiers

| Fichier / Dossier | Description |
|---|---|
| `data/` | Contient les données sources du projet. |
| `transactions_train.csv` | Fichier contenant les transactions H&M. |
| `infra/` | Contient les fichiers de configuration de l'infrastructure. |
| `kafka-compose.yml` | Configuration du déploiement de Kafka avec Docker Compose. |
| `producer.py` | Lit les transactions et les envoie vers Kafka. |
| `consumer.py` | Récupère et affiche les messages Kafka. |
| `requirements.txt` | Liste les dépendances Python nécessaires. |
| `README-KAFKA.md` | Documentation du module d'ingestion Kafka. |

## 5. Installation des dépendances

Depuis la racine du projet :

```powershell
python -m pip install -r .\ingestion\requirements.txt
```
Cette commande installe les dépendances définies dans requirements.txt, notamment pandas et kafka-python.

## 6. Démarrage de Kafka

```powershell
docker compose -f .\infra\kafka-compose.yml up -d
```
Cette commande démarre les services définis dans le fichier de configuration Docker Compose en arrière-plan.

Vérifier le conteneur :

```powershell
docker compose -f .\infra\kafka-compose.yml ps
```

Kafka est accessible depuis Windows sur `localhost:9092` et depuis les conteneurs du réseau Docker `voguemind-net` sur `kafka:29092`.

## 7. Exécution du producer
Le script producer.py permet de lire les transactions du fichier CSV et de les publier dans le topic fashion-transactions.

Envoyer 3 transactions pour un test rapide :

```powershell
python .\ingestion\producer.py --limit 3 --delay 0
```

Envoyer 1 000 transactions :

```powershell
python .\ingestion\producer.py --limit 1000 --delay 0.1
```

Le producer accepte deux paramètres :

- `--limit` : nombre de transactions à lire.
- `--delay` : délai entre deux envois, en secondes.

## 8. Format des événements

Chaque transaction est publiée dans le topic `fashion-transactions` au format JSON.

Exemple simplifié :

```json
{
  "transaction_id": "tx_0",
  "customer_id": "000058a12d5b43e67d225668fa1f8d618c13dc232df0cad8ffe7ad4a1091e318",
  "article_id": "0663713001",
  "timestamp": "2018-09-20",
  "price": 0.0508305084745762,
  "sales_channel_id": 2,
  "event_type": "purchase",
  "ingestion_timestamp": "2026-11-08T20:56:48.618647+00:00"
}
```

## 9. Vérification des messages Kafka

Lister les topics :

```powershell
docker exec voguemind-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Lire trois messages depuis le début du topic :

```powershell
docker exec voguemind-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic fashion-transactions --from-beginning --max-messages 3
```

## 10. Tests réalisés

Les tests suivants ont été effectués :

| Test                                   | Résultat                |
| -------------------------------------- | ----------------------- |
| Démarrage Kafka avec Docker Compose    | Réussi                  |
| Connexion du producer Python           | Réussi                  |
| Envoi de 1 000 transactions            | 1 000 envoyées, 0 échec |
| Envoi supplémentaire de 3 transactions | 3 envoyées, 0 échec     |
| Lecture de 3 messages JSON             | Réussi                  |
| Détection d'une panne Kafka            | Réussi                  |
| Redémarrage Kafka                      | Réussi                  |
| Lecture des messages après redémarrage | Réussi                  |

Les trois transactions du dernier test ont été enregistrées aux offsets `3041`, `3042` et `3043`.

## 11. Captures d'écran

Les captures suivantes présentent les résultats des tests du pipeline d'ingestion Kafka de VogueMind.

### 11.1. Démarrage de Kafka avec Docker

La capture montre le démarrage du conteneur `voguemind-kafka`.

![Démarrage Kafka](screenshots/Démarrage Kafka.png)

### 11.2. Réception des transactions avec le consumer

Le consumer Python reçoit les transactions H&M et affiche les informations des clients, articles, prix et dates.

![Consumer Kafka](screenshots/Consumer Kafka.png)

### 11.3. Ingestion de 1 000 transactions

Le producer a envoyé 1 000 transactions vers le topic `fashion-transactions`, sans échec.

![Bilan ingestion Kafka](screenshots/Bilan de 1 000 transactions.png)

### 11.4. Test d'envoi de 3 transactions

Ce test confirme l'envoi de trois événements avec les offsets Kafka `3041`, `3042` et `3043`.

![Test producer Kafka](screenshots/producer-test-3.png)

## 12. Arrêt de Kafka

```powershell
docker compose -f .\infra\kafka-compose.yml stop kafka
```

Pour le redémarrer :

```powershell
docker compose -f .\infra\kafka-compose.yml start kafka
```

Ne pas supprimer les volumes Docker contenant les données Kafka lors des opérations de maintenance.

## 13. Prochaine étape

Connecter Apache Spark Structured Streaming au topic `fashion-transactions` afin de traiter les événements et de les intégrer au pipeline Big Data VogueMind.
