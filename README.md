# Activité 8 — Airflow et CSV

Le dossier contient les deux parties de l'énoncé, le CSV d'origine et une solution complète.

## Ce que demande l'énoncé

1. Monter un dossier `data/` dans Airflow, à `/opt/airflow/data`, puis vérifier sa présence dans `airflow-apiserver` et `airflow-worker`.
2. Créer et déclencher le DAG `lecture_excel_dag` pour lire le CSV, afficher ses dimensions et son aperçu dans les logs.
3. Ajouter le résumé statistique, le filtrage des notes ≥ 12 et l'export `resultat_filtre.csv`, dans cet ordre.
4. Ajouter un graphique Streamlit fondé sur les données filtrées.

Le nom du DAG contient « excel » parce que l'énoncé l'impose, mais le fichier traité est bien un CSV. Le code mal indenté dans le PDF a été corrigé.

## Démarrage avec Docker

Docker Desktop doit être démarré et son moteur Linux opérationnel. Depuis ce dossier :

```powershell
copy .env.example .env
docker compose up airflow-init
docker compose up -d --build
docker compose exec airflow-apiserver ls /opt/airflow/data
docker compose exec airflow-worker ls /opt/airflow/data
```

Ouvrir <http://localhost:8081> (identifiants `airflow` / `airflow`). Activer `lecture_excel_dag`, cliquer sur **Trigger DAG**, attendre que les cinq tâches réussissent, puis consulter leurs logs. Le graphique est à <http://localhost:8501>. Le port 8081 permet de conserver un autre projet Airflow sur le port 8080.

Le DAG génère `data/resultat_filtre.csv`, puis prépare `data/donnees_graphique.csv` à partir de ce résultat. L'application Streamlit lit ce second fichier et dessine le graphique avec `st.bar_chart`; elle affiche aussi le CSV filtré. Streamlit est un serveur interactif, donc le DAG prépare les données et l'application affiche le graphique quand on ouvre la page.

Pour arrêter : `docker compose down`. Les fichiers dans `data/` restent sur le disque.

## Exécution locale du graphique sans Docker

Avec Python 3.12 et les fichiers de sortie déjà générés :

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python -m pip install "streamlit>=1.49,<2" "pandas>=2.2,<3"
$env:AIRFLOW_DATA_DIR = (Resolve-Path data).Path
.\.venv\Scripts\streamlit run streamlit/app.py
```

Le CSV fourni a 20 lignes et 4 colonnes. Le filtre `Note >= 12` retient 15 étudiants.
