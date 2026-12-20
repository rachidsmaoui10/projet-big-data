"""Interface de démonstration du modèle de prix NYC Yellow Taxi."""

from datetime import date, datetime, time
from pathlib import Path

import joblib
import pandas as pd
import streamlit as st

from features import ZONES
from inference import DEFAULT_MODEL, estimate, prepare_request

ROOT = Path(__file__).resolve().parents[1]
ZONE_FILE = ROOT / "data" / "external" / "taxi_zone_lookup.csv"

RATE_LABELS = {
    1: "Tarif standard",
    2: "JFK",
    3: "Newark",
    4: "Nassau / Westchester",
    5: "Tarif négocié",
    6: "Trajet en groupe",
    99: "Code inconnu (99)",
    None: "Non renseigné (ex. Flex Fare)",
}

STYLE = """
<style>
.block-container {
    max-width: 1180px;
    padding-top: 2rem;
    padding-bottom: 2rem;
}
[data-testid="stHeader"] {background: transparent;}
[data-testid="stForm"] {
    background: #ffffff;
    border: 1px solid #dfe5eb;
    border-radius: 14px;
    padding: 1.25rem 1.4rem;
}
.st-key-price_result {
    background: #ffffff;
    border-radius: 14px;
    border: 1px solid #dfe5eb;
    padding: 1.25rem;
}
.taxi-eyebrow {
    color: #825c09;
    font-weight: 650;
    font-size: .82rem;
    letter-spacing: .07em;
    text-transform: uppercase;
}
.taxi-title {
    color: #172b3b;
    font-size: clamp(1.7rem, 3vw, 2.45rem);
    line-height: 1.18;
    font-weight: 720;
    margin: .35rem 0 .45rem;
}
.taxi-output {
    background: #172b3b;
    color: #ffffff;
    padding: 1.4rem;
    border-radius: 12px;
    border-top: 5px solid #efbd32;
    margin: .5rem 0 1.05rem;
}
.taxi-output-label {color: #f3d37d; font-size: .95rem;}
.taxi-price {
    font-size: clamp(2.6rem, 5vw, 4rem);
    font-weight: 720;
    line-height: 1.15;
    margin: .2rem 0;
    font-variant-numeric: tabular-nums;
}
.taxi-currency {font-size: 1rem; color: #e2e8ef;}
</style>
"""


@st.cache_data
def load_zones(path, modified_ns):
    """Lire le référentiel TLC disponible localement.

    Parameters
    ----------
    path : str
        Chemin du CSV officiel.
    modified_ns : int
        Horodatage du fichier pour invalider le cache.

    Returns
    -------
    dict
        Identifiants TLC et libellés lisibles.

    Raises
    ------
    ValueError
        Référentiel absent, incomplet ou identifiants incohérents.
    """
    frame = pd.read_csv(
        path, usecols=["LocationID", "Borough", "Zone"],
        keep_default_na=False,
    )
    if frame["LocationID"].duplicated().any():
        raise ValueError("Identifiants TLC dupliqués.")
    if set(frame["LocationID"]) != set(ZONES):
        raise ValueError("Référentiel TLC incomplet ou incohérent.")
    if any(frame[col].str.strip().eq("").any()
           for col in ("Borough", "Zone")):
        raise ValueError("Libellés manquants dans le référentiel TLC.")
    return {
        int(row.LocationID): f"{row.Borough} · {row.Zone} ({row.LocationID})"
        for row in frame.itertuples(index=False)
    }


@st.cache_resource
def load_model(path, modified_ns):
    """Charger uniquement l'artefact local produit par notre entraînement.

    Parameters
    ----------
    path : str
        Chemin de l'artefact de confiance.
    modified_ns : int
        Horodatage permettant de recharger un modèle réentraîné.

    Returns
    -------
    dict
        Estimateur et contrat de variables.
    """
    return joblib.load(path)


def show_result(result):
    """Afficher la dernière estimation et ses hypothèses de calcul.

    Parameters
    ----------
    result : dict or None
        Résultat d'inférence et caractéristiques soumises.
    """
    st.subheader("Estimation du montant")
    if result is None:
        st.info("Renseignez le trajet, puis lancez l'estimation.")
        return

    price = f"{result['price']:,.2f}".replace(",", " ").replace(".", ",")
    st.markdown(
        '<div class="taxi-output">'
        '<div class="taxi-output-label">Montant estimé</div>'
        f'<div class="taxi-price">{price} $</div>'
        '<div class="taxi-currency">Dollars américains (USD)</div>'
        '</div>',
        unsafe_allow_html=True,
    )
    st.caption("TRAJET ESTIMÉ")
    st.write("**Départ**")
    st.write(result["pickup"])
    st.write("**Arrivée**")
    st.write(result["dropoff"])
    st.caption(result["departure"].strftime("%d/%m/%Y · %H:%M (New York)"))
    first, second = st.columns(2)
    first.metric("Distance", f"{result['distance']:.2f} mi")
    second.metric("Durée", f"{result['duration'] / 60:.2f} min")
    st.caption(f"Tarif : {result['rate']}")
    if not date(2025, 1, 1) <= result["departure"].date() < date(2025, 3, 1):
        st.warning(
            "Date hors période étudiée (janvier–février 2025). "
            "La performance n'a pas été vérifiée sur cette période."
        )
    st.caption(
        "Estimation conditionnelle aux informations fournies, "
        "non garantie comme prix final. Hors pourboires en espèces."
    )


def main():
    """Construire le formulaire et appeler le pipeline d'inférence."""
    st.set_page_config(
        page_title="NYC Yellow Taxi | Estimation",
        page_icon="🚕",
        layout="wide",
    )
    st.markdown(STYLE, unsafe_allow_html=True)
    st.markdown(
        '<div class="taxi-eyebrow">NYC Yellow Taxi</div>'
        '<div class="taxi-title">Estimation du prix d’un trajet</div>',
        unsafe_allow_html=True,
    )
    st.write(
        "Estimez le montant à partir de la distance, de la durée, "
        "des zones et du tarif applicable."
    )
    try:
        labels = load_zones(str(ZONE_FILE), ZONE_FILE.stat().st_mtime_ns)
    except (OSError, ValueError) as error:
        st.error(f"Référentiel des zones indisponible : {error}")
        st.caption("Fichier attendu : data/external/taxi_zone_lookup.csv")
        st.stop()
    if not DEFAULT_MODEL.is_file():
        st.error("Le modèle entraîné est introuvable.")
        st.code("python -u machine-learning_exercice5/train.py")
        st.stop()

    try:
        artifact = load_model(
            str(DEFAULT_MODEL), DEFAULT_MODEL.stat().st_mtime_ns
        )
        columns = artifact["features"]
    except (ValueError, OSError, KeyError) as error:
        st.error(f"Chargement du modèle impossible : {error}")
        st.stop()

    zone_ids = sorted(labels, key=labels.get)
    left, right = st.columns([1.3, 1], gap="large")
    with left:
        with st.form("trip_form"):
            st.subheader("Caractéristiques du trajet")
            pickup = st.selectbox(
                "Zone de départ", zone_ids, index=zone_ids.index(161),
                format_func=labels.get,
            )
            dropoff = st.selectbox(
                "Zone d'arrivée", zone_ids, index=zone_ids.index(237),
                format_func=labels.get,
            )
            c1, c2 = st.columns(2)
            departure_date = c1.date_input("Date", date(2025, 2, 15))
            departure_time = c2.time_input("Heure locale", time(18, 30))
            c1, c2 = st.columns(2)
            distance = c1.number_input(
                "Distance (miles)", min_value=0.01, max_value=500.0,
                value=3.2, step=0.1, format="%.2f",
                help="Distance parcourue ou estimation d'un itinéraire.",
            )
            duration_min = c2.number_input(
                "Durée (minutes)", min_value=0.02, max_value=1440.0,
                value=15.0, step=1.0, format="%.2f",
                help="Durée mesurée ou estimée, convertie en secondes.",
            )
            rate = st.selectbox(
                "Tarif applicable", list(RATE_LABELS),
                format_func=RATE_LABELS.get,
                help="Non renseigné uniquement si le tarif est absent.",
            )
            passengers = None
            if "passengers" in columns:
                passengers = st.selectbox(
                    "Nombre de passagers", [None, *range(10)],
                    format_func=lambda value: (
                        "Non renseigné" if value is None else str(value)
                    ),
                )
            submitted = st.form_submit_button(
                "Estimer le prix", type="primary",
                use_container_width=True,
            )

    with right:
        if submitted:
            st.session_state.pop("last_estimate", None)
            try:
                departure = datetime.combine(departure_date, departure_time)
                duration = int(round(duration_min * 60))
                features = prepare_request(
                    departure.isoformat(sep=" "), distance, duration,
                    pickup, dropoff, rate, passengers, columns,
                )
                price = estimate(artifact, features)
                st.session_state["last_estimate"] = {
                    "price": price, "pickup": labels[pickup],
                    "dropoff": labels[dropoff], "departure": departure,
                    "distance": distance, "duration": duration,
                    "rate": RATE_LABELS[rate],
                }
            except (ValueError, OSError, KeyError) as error:
                st.error(f"Estimation impossible : {error}")
        with st.container(key="price_result"):
            show_result(st.session_state.get("last_estimate"))

    st.divider()
    st.caption(
        "Données historiques : NYC TLC Yellow Taxi, janvier–février 2025. "
        "Pour une estimation avant départ, fournir une distance et une "
        "durée estimées ainsi que le tarif applicable."
    )


if __name__ == "__main__":
    main()
