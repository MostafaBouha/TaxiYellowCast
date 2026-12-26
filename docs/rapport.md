# Rapport : pipeline Big Data, tarifs des taxis NYC (20 pages maximum)

## 1. Cas métier et données
Estimer au départ le tarif au compteur (`fare_amount`, USD) d’un Yellow Taxi.
Source : NYC TLC Trip Record Data, données publiques (conditions d’utilisation : citer la page officielle consultée).
Un événement = une course. Identifiant : mois + numéro de ligne. Horodatage : heure de prise en charge.
Variables : distance, passagers, zones de départ et d’arrivée, code tarifaire, heure, jour.
Hypothèse : la distance est celle estimée par le GPS au départ. La distance enregistrée (réalisée) la remplace ici, ce qui rend l’évaluation optimiste.
Exclus pour éviter la fuite de données : total_amount, pourboire, péages, heure d’arrivée, durée.
Volume, qualité, lignes rejetées : À compléter.

## 2. Architecture et lancement
Reprendre le schéma et les étapes du README. Conteneurs : NameNode, 2 DataNodes, Spark master, 2 workers, client, archive, predict, Kafka, PostgreSQL, producteur, dashboard.
Versions : Spark 3.5.1, Hadoop 3.3.6, Kafka 3.7.0, PostgreSQL 16.4.

## 3. Analyse batch et ML
Découpage temporel : entraînement 1 au 21 janvier, validation 22 au 25, test 26 au 31.
Référence : moyenne. Modèles : régression linéaire, Random Forest, GBT. Le meilleur en validation est réglé (grille de 4 combinaisons), puis évalué sur le test. Modèle : hdfs:///taxi/models/v1.
| Modèle | RMSE | MAE | R² |
|---|---|---|---|
| À compléter avec l’onglet Modèles | | | |
Interprétation et limites : À compléter.

## 4. Streaming et restitution
Inférence par micro-lots de 3 s, checkpoints HDFS, écriture PostgreSQL, actualisation 5 s.
Délai observé : À compléter. Test de reprise : À compléter.

## 5. Contributions et bilan
| Étudiant | Nom | Tâches réalisées |
|---|---|---|
| 1 | | |
| 2 | | |
| 3 | | |
| 4 | | |
Tâches communes, difficultés, solutions, limites : À compléter.
