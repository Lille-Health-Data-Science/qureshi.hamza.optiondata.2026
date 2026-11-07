"""TP séance 2 · Cas d'usage : le flux FHIR quotidien des glycémies.

extraire (API FHIR, pagination) → aplatir (Parquet) → valider (Pandera) → charger (DuckDB, idempotent)
Le guide pas à pas est dans TD.md (partie 04).

Avant de commencer :
  - copier ce fichier dans dags/ ;
  - créer le pool api_fhir : Admin › Pools › + , nom api_fhir, 3 places.
Sans réseau : déclencher avec le paramètre source = fichier (formulaire « Trigger »).
"""
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import Asset, Param, dag, task
from airflow.timetables.trigger import CronTriggerTimetable

DONNEES = Path(__file__).resolve().parents[1] / "donnees"
BASE = os.environ.get("FHIR_BASE", "https://hapi.fhir.org/baseR4")   # panne volontaire (TD.md, 4.4) : mettre une mauvaise URL
UNITES = ["g/L", "mg/dL", "mmol/L"]
EXEMPLE = DONNEES / "exemple" / "glycemies_exemple.ndjson"     # repli sans réseau (données de la séance 1)
glycemies = Asset("glycemies")


def jour(data_interval_start) -> str:
    """Le jour traité ; une exécution manuelle n'a pas d'intervalle : on prend la veille."""
    return (data_interval_start or datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")


def alerter(context):
    """Appelée quand une tâche échoue définitivement (après ses retries)."""
    ti = context["ti"]
    message = f"ALERTE {datetime.now():%H:%M:%S} · {ti.dag_id}.{ti.task_id} en échec : {context.get('exception')}"
    print(message)
    with open(DONNEES / "alertes.log", "a") as f:
        f.write(message + "\n")

@dag(schedule=CronTriggerTimetable("0 6 * * *", timezone="Europe/Paris", interval=timedelta(days=1)),
     start_date=datetime(2026, 11, 1), catchup=False, tags=["fhir", "tp"],
     default_args={"on_failure_callback": alerter},
     params={"source": Param("api", enum=["api", "fichier"],
                             description="api : serveur FHIR public ; fichier : données d'exemple, sans réseau")})
def fhir_glycemies_quotidien():

    # En production : retries=5, retry_delay=2 min ; raccourci ici pour voir la panne pendant le TP
    @task(pool="api_fhir", retries=3, retry_delay=timedelta(seconds=20))
    def extraire(params=None, data_interval_start=None) -> str:
        """Étape 1 : glycémies (LOINC 2345-7) modifiées depuis le début de l'intervalle, toutes pages."""
        import requests

        chemin = DONNEES / "brut" / f"glycemies_{jour(data_interval_start)}.ndjson"
        chemin.parent.mkdir(parents=True, exist_ok=True)
        if params["source"] == "fichier":
            chemin.write_text(EXEMPLE.read_text())
            print("Source fichier :", EXEMPLE)
            return str(chemin)

        url = f"{BASE}/Observation"
        requete = {"code": "http://loinc.org|2345-7", "_count": 100,
                   "_lastUpdated": f"ge{jour(data_interval_start)}"}
        ressources = []

        while url:
            r = requests.get(
                url,
                params=requete,
                headers={"Accept": "application/fhir+json"},
                timeout=30
            )

            r.raise_for_status()
            bundle = r.json()

            for entree in bundle.get("entry", []):
                ressources.append(entree["resource"])

            url_suivante = None

            for lien in bundle.get("link", []):
                if lien.get("relation") == "next":
                    url_suivante = lien["url"]
                    break

            url = url_suivante
            requete = None

        chemin.write_text("".join(json.dumps(o) + "\n" for o in ressources))
        print(len(ressources), "ressources écrites dans", chemin)
        return str(chemin)                            # XCom : un chemin, pas les données

    @task
    def aplatir(chemin: str) -> str:
        """Étape 2 : une ligne par Observation (id, patient, date, statut, valeur, unite), en Parquet."""
        import pandas as pd


        lignes = []

        with open(chemin, "r", encoding="utf-8") as fichier:
            for ligne in fichier:
                if not ligne.strip():
                    continue

                observation = json.loads(ligne)

                quantite = observation.get("valueQuantity") or {}
                sujet = observation.get("subject") or {}
                reference = sujet.get("reference")

                lignes.append({
                    "id": observation.get("id"),
                    "patient": reference.split("/")[-1] if reference else None,
                    "date": observation.get("effectiveDateTime") or observation.get("issued"),
                    "statut": observation.get("status"),
                    "valeur": quantite.get("value"),
                    "unite": quantite.get("unit")
                })

        df = pd.DataFrame(
            lignes,
            columns=["id", "patient", "date", "statut", "valeur", "unite"]
        )

        sortie = DONNEES / "parquet" / (Path(chemin).stem + ".parquet")
        sortie.parent.mkdir(parents=True, exist_ok=True)

        df.to_parquet(sortie, index=False)

        print("Nombre de lignes :", len(df))
        print("Unités :", df["unite"].value_counts(dropna=False).to_dict())

        return str(sortie)

   
    @task
    def valider(chemin: str) -> str:
        """Étape 3 : validation des glycémies avec Pandera."""
        import pandas as pd
        import pandera.pandas as pa

        df = pd.read_parquet(chemin)
        df["valeur"] = pd.to_numeric(df["valeur"], errors="coerce")

        schema = pa.DataFrameSchema({
            "unite": pa.Column(
                checks=pa.Check.isin(UNITES),
                nullable=False
            ),
            "valeur": pa.Column(
                checks=pa.Check.gt(0),
                nullable=False
            ),
            "patient": pa.Column(
                checks=pa.Check(
                    lambda s: s.fillna("").astype(str).str.strip() != ""
                ),
                nullable=False
            )
        }, drop_invalid_rows=True)

        df_valides = schema.validate(df, lazy=True)

        nb_valides = len(df_valides)
        nb_rejetees = len(df) - nb_valides

        print("Lignes valides :", nb_valides)
        print("Lignes rejetées :", nb_rejetees)

        sortie = DONNEES / "valide" / Path(chemin).name
        sortie.parent.mkdir(parents=True, exist_ok=True)

        df_valides.to_parquet(sortie, index=False)

        return str(sortie)


    @task(outlets=[glycemies])
    def charger(chemin: str, data_interval_start=None):
        """Étape 4 : DELETE + INSERT du jour dans donnees/entrepot.duckdb, donc rejouable sans doublon."""
        import duckdb


        date_jour = jour(data_interval_start)

        con = duckdb.connect(str(DONNEES / "entrepot.duckdb"))

        try:
            con.execute("""
                CREATE TABLE IF NOT EXISTS glycemies (
                    id VARCHAR,
                    patient VARCHAR,
                    date_observation VARCHAR,
                    statut VARCHAR,
                    valeur DOUBLE,
                    unite VARCHAR,
                    valeur_mg_dl DOUBLE,
                    jour_traitement DATE
                )
            """)

            con.execute("BEGIN TRANSACTION")

            con.execute("""
                DELETE FROM glycemies
                WHERE jour_traitement = ?
            """, [date_jour])

            con.execute("""
                INSERT INTO glycemies
                SELECT
                    id,
                    patient,
                    "date",
                    statut,
                    valeur,
                    unite,
                    CASE
                        WHEN unite = 'g/L' THEN valeur * 100
                        WHEN unite = 'mg/dL' THEN valeur
                        WHEN unite = 'mmol/L' THEN valeur * 18.0182
                    END,
                    CAST(? AS DATE)
                FROM read_parquet(?)
            """, [date_jour, chemin])

            con.execute("COMMIT")

            nb_jour = con.execute("""
                SELECT COUNT(*) FROM glycemies
                WHERE jour_traitement = ?
            """, [date_jour]).fetchone()[0]

            total = con.execute("""
                SELECT COUNT(*) FROM glycemies
            """).fetchone()[0]

            print("Glycémies chargées :", nb_jour)
            print("Total :", total)

        except Exception:
            con.execute("ROLLBACK")
            raise

        finally:
            con.close()


    charger(valider(aplatir(extraire())))


fhir_glycemies_quotidien()

