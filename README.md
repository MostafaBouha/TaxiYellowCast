# Prédiction en temps réel du tarif des taxis de New York

## Architecture
```mermaid
flowchart LR
 D[NYC TLC Parquet] --> P[Producteur Python] --> K[(Kafka taxi-trips)]
 K --> A[Spark archive] --> H[(HDFS 2 DataNodes, réplication 2)]
 H --> T[Spark SQL + Spark ML] --> M[(Modèle v1 sur HDFS)]
 K --> S[Structured Streaming]
 M --> S --> DB[(PostgreSQL)]
 T --> DB --> UI[Streamlit]
```

## Prérequis
Docker Desktop (Windows : backend WSL 2), 16 Go de RAM conseillés (10 Go alloués à Docker), 4 cœurs, 20 Go libres, Internet.

## Lancement (depuis le dossier du projet)
1. `copy .env.example .env` (Linux/Mac : `cp`), puis changer le mot de passe.
2. `docker compose build`
3. `docker compose up -d`
4. Vérifier : HDFS http://localhost:9870 (2 DataNodes), Spark http://localhost:8080 (2 workers).
5. Archivage : `docker compose --profile stream up -d archive`
6. Historique (janvier) : `docker compose run --rm producer --month 2024-01 --limit 200000`
7. Attendre 1 à 2 min, puis vérifier : `docker compose exec namenode hdfs dfs -du -h /taxi/raw`
8. Entraînement : `docker compose exec spark-client /app/infra/submit.sh /app/batch/train.py 3`
9. Inférence : `docker compose --profile stream up -d predict`, attendre environ 1 min.
10. Flux réel (février) : `docker compose run --rm producer --month 2024-02 --limit 20000 --rate 20`
11. Dashboard : http://localhost:8501

## Vérifier la reprise
Pendant le flux : `docker compose restart predict`. Le job reprend depuis son checkpoint HDFS.
La livraison est « au moins une fois » : le dashboard déduplique par event_id.

## Dépannage
- Logs : `docker compose logs -f predict`
- « Initial job has not accepted any resources » : un autre job occupe les cœurs (voir :8080).
- Erreur `\r` ou `submit.sh not found` sous Windows : convertir infra/submit.sh en fins de ligne LF (VS Code, en bas à droite).
- Arrêt : `docker compose --profile stream down` (ajouter `-v` efface toutes les données).
