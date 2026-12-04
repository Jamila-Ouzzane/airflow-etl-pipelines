# Activité 8 : Airflow et CSV

Version anglaise et présentation complète : [README.md](README.md).

## Ce que demande l'énoncé

1. Monter un dossier `data/` dans Airflow, à `/opt/airflow/data`, puis vérifier sa présence dans `airflow-apiserver` et `airflow-worker`.
2. Créer et déclencher le DAG `lecture_excel_dag` pour lire le CSV, afficher ses dimensions et son aperçu dans les logs.
3. Ajouter le résumé statistique, le filtrage des notes ≥ 12 et l'export `resultat_filtre.csv`, dans cet ordre.
4. Ajouter un graphique Streamlit fondé sur les données filtrées.

Le nom du DAG contient « excel » parce que l'énoncé l'impose, mais le fichier traité est bien un CSV. Le code mal indenté dans le PDF a été corrigé.

## Démarrage avec Docker

Docker Desktop doit être démarré. Depuis ce dossier :

```powershell
copy .env.example .env
docker compose up airflow-init
docker compose up -d --build
docker compose exec airflow-apiserver ls /opt/airflow/data
docker compose exec airflow-worker ls /opt/airflow/data
```

Ouvrir <http://localhost:8081> (identifiants `airflow` / `airflow`). Activer `lecture_excel_dag`, cliquer sur **Trigger**, attendre que les cinq tâches réussissent, puis consulter leurs logs. Le tableau de bord est à <http://localhost:8501>. Le port 8081 permet de conserver un autre projet Airflow sur le port 8080.

Le DAG génère `data/resultat_filtre.csv`, puis `data/donnees_graphique.csv` à partir de ce résultat. Le CSV fourni a 20 lignes et 4 colonnes ; le filtre `Note >= 12` retient 15 étudiants.

## Extensions

- `rest_countries_to_csv` : interroge l'API REST Countries (avec repli sur l'API de la Banque mondiale) et enregistre les pays dans `data/countries.csv`.
- `weather_to_csv` : interroge l'API Open-Meteo et enregistre la météo des villes dans `data/weather.csv`.
- Le tableau de bord Streamlit présente les trois jeux de données (onglets Notes, Pays, Météo).
- Tests automatisés et intégration continue avec GitHub Actions.

Pour arrêter : `docker compose down`. Les fichiers dans `data/` restent sur le disque.
