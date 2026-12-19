"""Tableau de bord décisionnel NYC Yellow Taxi, connecté à PostgreSQL."""

from html import escape

import pandas as pd
import plotly.graph_objects as go
import psycopg
import streamlit as st

from data_access import load_dashboard, load_options


# Identité visuelle : jaune taxi, bleu encre et vert pétrole.
INK = "#172B3B"
NAVY = "#23465F"
GOLD = "#E6B323"
GOLD_DARK = "#A66D00"
TEAL = "#087E83"
MUTED = "#607486"
GRID = "#E7EDF2"
BG = "#F4F6F9"
WHITE = "#FFFFFF"

st.set_page_config(
    page_title="NYC Yellow Taxi | Analytics",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    '\n'
    '<style>\n'
    '[data-testid="stAppViewContainer"]{background:#F4F6F9;}\n'
    '[data-testid="stHeader"]{background:rgba(244,246,249,.95);}\n'
    '[data-testid="stSidebar"]{background:#FFFFFF;'
    'border-right:1px solid #E1E7EE;}\n'
    '.block-container{max-width:1600px;padding-top:2.1rem;'
    'padding-bottom:2rem;}\n'
    '[data-testid="stSidebar"] [data-testid="stForm"]{border:0;padding:0;}\n'
    '[data-testid="stFormSubmitButton"] button{width:100%;}\n'
    '[data-testid="stPlotlyChart"]{background:#fff;'
    'border:1px solid #E1E7EE;\n'
    '    border-radius:14px;box-shadow:0 2px 6px rgba(23,43,59,.035);}\n'
    '[data-testid="stTabs"] [data-baseweb="tab-list"]{gap:18px;}\n'
    '[data-testid="stTabs"] [data-baseweb="tab"]{font-weight:600;}\n'
    '.nyc-header{display:flex;align-items:center;gap:15px;'
    'margin-bottom:12px;}\n'
    '.nyc-emblem{display:grid;place-items:center;flex-shrink:0;'
    'width:52px;height:52px;\n'
    '    background:#E6B323;color:#172B3B;border-radius:12px;'
    'font-weight:850;font-size:15px;\n'
    '    letter-spacing:-.7px;box-shadow:0 3px 8px rgba(166,109,0,.14);}\n'
    '.nyc-heading{margin:0;color:#172B3B;font-size:clamp(24px,3vw,38px);\n'
    '    font-weight:800;letter-spacing:-1.1px;line-height:1.15;}\n'
    '.nyc-sub{font-size:13px;color:#607486;margin-top:3px;line-height:1.5;}\n'
    '.nyc-source{display:flex;align-items:center;gap:7px;flex-wrap:wrap;\n'
    '    color:#526A7D;font-size:12px;margin:0 0 16px;}\n'
    '.nyc-source-dot{width:8px;height:8px;background:#087E83;'
    'border-radius:50%;}\n'
    '.kpi-grid{display:grid;'
    'grid-template-columns:repeat(5,minmax(0,1fr));gap:12px;\n'
    '    margin:6px 0 8px;}\n'
    '.kpi-grid.compact{grid-template-columns:repeat(3,minmax(0,1fr));}\n'
    '.kpi-card{background:#fff;min-width:0;container-type:inline-size;'
    'border:1px solid #E1E7EE;\n'
    '    border-top:3px solid var(--accent,#E6B323);border-radius:11px;\n'
    '    padding:14px 15px 13px;min-height:110px;'
    'box-shadow:0 2px 5px rgba(23,43,59,.04);}\n'
    '.kpi-label{font-size:12px;font-weight:650;color:#607486;'
    'line-height:1.25;}\n'
    '.kpi-value{font-size:clamp(18px,16cqi,30px);font-weight:800;'
    'color:#172B3B;\n'
    '    letter-spacing:-.6px;line-height:1.25;margin:5px 0;'
    'overflow-wrap:normal;\n'
    '    font-variant-numeric:tabular-nums;}\n'
    '.kpi-detail{font-size:11.5px;line-height:1.35;color:#607486;'
    'overflow-wrap:anywhere;}\n'
    '.insight{display:flex;align-items:flex-start;gap:9px;'
    'background:#FFFDF5;\n'
    '    border:1px solid #F2DF9C;border-radius:9px;padding:10px 13px;'
    'color:#293C4A;\n'
    '    font-size:13px;line-height:1.45;margin:2px 0 12px;}\n'
    '.insight strong{color:#785000;}\n'
    '@media (max-width:1150px){.kpi-grid{'
    'grid-template-columns:repeat(3,minmax(0,1fr));}}\n'
    '@media (max-width:700px){.kpi-grid,.kpi-grid.compact{'
    'grid-template-columns:repeat(2,minmax(0,1fr));}}\n'
    '@media (max-width:420px){.kpi-grid,.kpi-grid.compact{'
    'grid-template-columns:1fr;}}\n'
    '</style>\n',
    unsafe_allow_html=True,
)

MONTHS_FR = (
    "Janvier", "Février", "Mars", "Avril", "Mai", "Juin", "Juillet",
    "Août", "Septembre", "Octobre", "Novembre", "Décembre",
)
BOROUGH_LABELS = {
    "Unknown": "Non identifié", "N/A": "Non applicable",
    "EWR": "Newark (EWR)",
}
PAYMENT_LABELS = {
    "Credit card": "Carte bancaire", "Cash": "Espèces",
    "Flex Fare": "Flex Fare",
    "No charge": "Sans facturation", "Dispute": "Litige", "Unknown": "Inconnu",
    "Voided trip": "Trajet annulé",
}
RATE_LABELS = {
    "Standard rate": "Tarif standard", "JFK": "JFK", "Newark": "Newark",
    "Nassau or Westchester": "Nassau / Westchester",
    "Negotiated fare": "Tarif négocié", "Group ride": "Trajet en groupe",
    "Unknown": "Tarif inconnu (99)",
}


def number(value, digits=0):
    """Formater un scalaire avec les conventions françaises.

    Parameters
    ----------
    value : float or int or None
        Valeur numérique éventuellement manquante.
    digits : int, default=0
        Nombre de décimales affichées.

    Returns
    -------
    str
        Nombre formaté, ou tiret si la valeur est manquante.
    """
    if pd.isna(value):
        return "—"
    return f"{value:,.{digits}f}".replace(",", " ").replace(".", ",")


def usd(value):
    """Formater un montant en dollars américains.

    Parameters
    ----------
    value : float or None
        Montant en USD, éventuellement manquant.

    Returns
    -------
    str
        Montant à deux décimales suivi du symbole dollar, ou tiret.
    """
    return f"{number(value, 2)} $" if not pd.isna(value) else "—"


def compact(value, currency=False):
    """Abréger les grandes valeurs pour l'affichage.

    Parameters
    ----------
    value : float or int or None
        Valeur numérique éventuellement manquante.
    currency : bool, default=False
        Ajouter l'unité monétaire en dollars si nécessaire.

    Returns
    -------
    str
        Valeur formatée avec unités k, M ou Md selon sa magnitude.
    """
    if pd.isna(value):
        return "—"
    magnitude = abs(value)
    symbol = "$" if currency else ""
    if magnitude >= 1_000_000_000:
        return f"{number(value / 1_000_000_000, 2)} Md{symbol}"
    if magnitude >= 1_000_000:
        return f"{number(value / 1_000_000, 2)} M{symbol}"
    if magnitude >= 1_000:
        return f"{number(value / 1_000, 1)} k{symbol}"
    return usd(value) if currency else number(value)


def month_label(value):
    """Convertir un mois source en libellé français.

    Parameters
    ----------
    value : str or datetime.date
        Mois source dont la représentation commence par YYYY-MM.

    Returns
    -------
    str
        Nom du mois en français suivi de l'année.
    """
    label = str(value)[:7]
    year, month = label.split("-")
    return f"{MONTHS_FR[int(month) - 1]} {year}"


def borough_label(value):
    """Traduire les libellés de districts particuliers.

    Parameters
    ----------
    value : str
        Libellé du district TLC.

    Returns
    -------
    str
        Libellé français si connu, sinon libellé original.
    """
    return BOROUGH_LABELS.get(value, value)


def payment_label(value):
    """Traduire le mode de paiement pour l'interface.

    Parameters
    ----------
    value : str
        Libellé stocké dans la dimension PostgreSQL.

    Returns
    -------
    str
        Libellé français si connu, sinon libellé original.
    """
    return PAYMENT_LABELS.get(value, value)


def rate_label(value):
    """Traduire le code tarifaire et signaler les valeurs absentes.

    Parameters
    ----------
    value : str or None
        Libellé tarifaire ou valeur manquante.

    Returns
    -------
    str
        Libellé français, original ou catégorie Flex Fare non renseignée.
    """
    return (
        "Non renseigné (Flex Fare)"
        if pd.isna(value) else RATE_LABELS.get(value, value)
    )


def cards(items, compact_grid=False):
    """Afficher les indicateurs clés dans des cartes HTML.

    Parameters
    ----------
    items : iterable of tuple
        Quadruplets libellé, valeur formatée, détail et couleur d'accent.
    compact_grid : bool, default=False
        Utiliser la grille de trois colonnes plutôt que cinq.
    """
    parts = [
        '<div class="kpi-grid' + (' compact' if compact_grid else '') + '">'
    ]
    for label, value, detail, accent in items:
        parts.append(
            f'<div class="kpi-card" style="--accent:{accent}">'
            f'<div class="kpi-label">{escape(str(label))}</div>'
            f'<div class="kpi-value">{escape(str(value))}</div>'
            f'<div class="kpi-detail">{escape(str(detail))}</div></div>'
        )
    parts.append('</div>')
    st.markdown(''.join(parts), unsafe_allow_html=True)


def insight(label, value):
    """Afficher une observation décisionnelle avec contenu échappé.

    Parameters
    ----------
    label : str
        Intitulé de l'observation.
    value : str
        Texte calculé à afficher.
    """
    st.markdown(
        f'<div class="insight"><span><strong>{escape(label)}</strong> '
        f'{escape(value)}</span></div>',
        unsafe_allow_html=True,
    )


@st.cache_data(ttl=300)
def get_options():
    """Charger les dimensions de filtrage avec le cache Streamlit.

    Returns
    -------
    tuple of tuple
        Mois sources, districts et modes de paiement disponibles.
    """
    return load_options()


@st.cache_data(ttl=300, max_entries=8, show_spinner=False)
def get_data(months, departures, arrivals, payments, hours):
    """Charger les agrégats SQL du périmètre sélectionné.

    Parameters
    ----------
    months : tuple of str
        Mois sources YYYY-MM.
    departures, arrivals, payments : tuple of str
        Libellés exacts des dimensions PostgreSQL.
    hours : tuple of int
        Bornes inclusives des heures locales de départ.

    Returns
    -------
    pandas.DataFrame
        Sections et indicateurs du dashboard, mis en cache par périmètre.
    """
    return load_dashboard(months, departures, arrivals, payments, hours)


def show_chart(fig, key, title, *, height=325, horizontal=False):
    """Appliquer la charte graphique et afficher une figure Plotly.

    Parameters
    ----------
    fig : plotly.graph_objects.Figure
        Figure à mettre en forme.
    key : str
        Identifiant unique du graphique dans Streamlit.
    title : str
        Titre affiché.
    height : int, default=325
        Hauteur de la figure en pixels.
    horizontal : bool, default=False
        Adapter la marge gauche aux graphiques horizontaux.
    """
    fig.update_layout(
        template="plotly_white",
        paper_bgcolor=WHITE,
        plot_bgcolor=WHITE,
        title=dict(text=title, x=0.045, xanchor="left", y=0.96,
                   font=dict(size=17, color=INK, family="Arial")),
        font=dict(family="Arial, sans-serif", size=12, color=MUTED),
        height=height,
        margin=dict(l=20 if horizontal else 50, r=28, t=63, b=45),
        showlegend=False,
        hoverlabel=dict(bgcolor=WHITE, font_color=INK, bordercolor=GRID),
        bargap=0.28,
    )
    fig.update_xaxes(showline=False, zeroline=False, fixedrange=True,
                     gridcolor=GRID, tickfont=dict(size=11, color=MUTED),
                     automargin=True)
    fig.update_yaxes(showline=False, zeroline=False, fixedrange=True,
                     gridcolor=GRID, tickfont=dict(size=11, color=MUTED),
                     automargin=True)
    st.plotly_chart(
        fig, key=key, width="stretch", theme=None,
        config={
            "displaylogo": False, "responsive": True,
            "toImageButtonOptions": {
                "format": "png", "filename": key, "scale": 2
            },
        },
    )


def line_chart(frame, field, color, *, is_money=False, boundary=None):
    """Construire une série journalière avec points de bordure.

    Parameters
    ----------
    frame : pandas.DataFrame
        Données contenant pickup_date et la mesure à tracer.
    field : str
        Nom de la colonne contenant la mesure.
    color : str
        Couleur de la série.
    is_money : bool, default=False
        Utiliser le format monétaire dans les infobulles et sur l'axe.
    boundary : pandas.Series or None, default=None
        Masque booléen des dates de bordure à signaler.

    Returns
    -------
    plotly.graph_objects.Figure
        Figure de la série journalière.
    """
    x = pd.to_datetime(frame["pickup_date"])
    y = frame[field]
    fmt = "%{y:,.2f} $" if is_money else "%{y:,.0f} trajets"
    fill = "rgba(8,126,131,0.10)" if color == TEAL else "rgba(35,70,95,0.10)"
    fig = go.Figure(go.Scatter(
        x=x, y=y, mode="lines+markers", line=dict(color=color, width=2.6),
        marker=dict(size=4, color=color), fill="tozeroy", fillcolor=fill,
        hovertemplate=f"%{{x|%d/%m/%Y}}<br>{fmt}<extra></extra>",
        name="",
    ))
    if boundary is not None and boundary.any():
        fig.add_trace(go.Scatter(
            x=x[boundary], y=y[boundary], mode="markers",
            marker=dict(size=8, color="#A8B5C0", symbol="diamond"),
            hovertemplate=(
                f"%{{x|%d/%m/%Y}} · Journée partielle<br>"
                f"{fmt}<extra></extra>"
            ),
        ))
    fig.update_xaxes(showgrid=False, nticks=7, tickformat="%d/%m")
    fig.update_yaxes(tickformat=".2s", rangemode="tozero",
                     ticksuffix=" $" if is_money else "")
    return fig


def ranked_chart(frame, label, value="trips", *, color=NAVY,
                 percent=False, currency=False):
    """Construire des barres horizontales ordonnées.

    Parameters
    ----------
    frame : pandas.DataFrame
        Données agrégées à représenter.
    label : str
        Colonne des libellés.
    value : str, default='trips'
        Colonne de la mesure numérique.
    color : str, default=NAVY
        Couleur principale des barres.
    percent : bool, default=False
        Afficher des pourcentages.
    currency : bool, default=False
        Afficher des montants en dollars.

    Returns
    -------
    plotly.graph_objects.Figure
        Figure des valeurs classées par ordre croissant.
    """
    ordered = frame.sort_values(value, ascending=True)
    values = ordered[value].tolist()
    labels = ordered[label].astype(str).tolist()
    formatted = [
        f"{number(v, 1)} %" if percent else usd(v) if currency else compact(v)
        for v in values
    ]
    colors = [color] * len(values)
    if colors:
        colors[-1] = GOLD if not percent else TEAL
    fig = go.Figure(go.Bar(
        x=values, y=labels, orientation="h", marker_color=colors,
        text=formatted, textposition="outside", cliponaxis=False,
        textfont=dict(color=INK, size=11),
        hovertemplate=("%{y}<br>%{x:,.2f} %<extra></extra>" if percent
                       else "%{y}<br>%{x:,.2f} $<extra></extra>" if currency
                       else "%{y}<br>%{x:,.0f} trajets<extra></extra>"),
    ))
    maximum = max(values, default=1)
    fig.update_xaxes(
        range=[0, max(1, maximum * 1.24)],
        tickformat=".1f" if percent else ".0f" if currency else ".2s",
        ticksuffix=" %" if percent else " $" if currency else "",
    )
    fig.update_yaxes(
        showgrid=False, categoryorder="array", categoryarray=labels
    )
    return fig


# Chargement des dimensions et filtres paramétrés.
try:
    months, boroughs, payments = get_options()
except (psycopg.Error, KeyError):
    st.error(
        "Connexion au Data Warehouse indisponible. "
        "Vérifiez le service PostgreSQL et l'environnement .env."
    )
    st.stop()

if not months:
    st.warning("Aucune période disponible dans PostgreSQL.")
    st.stop()

with st.sidebar:
    st.markdown("### Périmètre d’analyse")
    st.caption("Sans sélection, toutes les valeurs sont incluses.")
    with st.form("filters"):
        selected_months = tuple(st.multiselect(
            "Mois source", months, format_func=month_label,
            placeholder="Toutes les périodes",
        )) or months
        departures = tuple(st.multiselect(
            "Départ · district", boroughs, format_func=borough_label,
            placeholder="Tous les districts",
        )) or boroughs
        arrivals = tuple(st.multiselect(
            "Arrivée · district", boroughs, format_func=borough_label,
            placeholder="Tous les districts",
        )) or boroughs
        selected_payments = tuple(st.multiselect(
            "Type de paiement", payments, format_func=payment_label,
            placeholder="Tous les paiements",
        )) or payments
        hours = st.slider("Heure de départ", 0, 23, (0, 23))
        st.form_submit_button("Appliquer les filtres", type="primary")

    st.divider()
    if st.button("Actualiser les données SQL", width="stretch"):
        get_options.clear()
        get_data.clear()
        st.rerun()
    st.caption(
        "Source : NYC Taxi & Limousine Commission. Les districts "
        "non identifiés ou non applicables restent inclus dans les totaux."
    )

period = " · ".join(month_label(m) for m in selected_months)
st.markdown(
    '<div class="nyc-header"><div class="nyc-emblem">NYC</div>'
    '<div><h1 class="nyc-heading">Yellow Taxi — '
    'Pilotage de l’activité</h1>'
    '<div class="nyc-sub">Demande observée, flux de déplacements '
    'et montants enregistrés</div></div></div>',
    unsafe_allow_html=True,
)
st.markdown(
    '<div class="nyc-source"><span class="nyc-source-dot"></span>'
    '<strong>PostgreSQL Data Warehouse</strong> &nbsp;·&nbsp; '
    f'{escape(period)} &nbsp;·&nbsp; Heure locale de New York</div>',
    unsafe_allow_html=True,
)

try:
    with st.spinner("Calcul des indicateurs OLAP dans PostgreSQL…"):
        data = get_data(
            selected_months, departures, arrivals, selected_payments, hours
        )
except psycopg.Error:
    st.error(
        "La requête PostgreSQL n'a pas abouti. "
        "Consultez le terminal Streamlit."
    )
    st.stop()


def section(name):
    """Extraire une section du résultat OLAP courant.

    Parameters
    ----------
    name : str
        Nom de section dans la colonne section.

    Returns
    -------
    pandas.DataFrame
        Copie indépendante des lignes de la section demandée.
    """
    return data.loc[data["section"] == name].copy()


summary_total = section("total")
if summary_total.empty:
    st.error("Aucun résultat total retourné par la requête OLAP.")
    st.stop()

total = summary_total.iloc[0]
trips = int(total["trips"])
if not trips:
    st.info(
        "Aucun trajet ne correspond aux filtres sélectionnés. "
        "Modifiez le périmètre à gauche."
    )
    st.stop()

net = total["amount_cents"] / 100
paid_trips = int(total["paid_trips"])
price = total["paid_cents"] / 100 / paid_trips if paid_trips else None
mean_distance = total["miles"] / trips
mean_minutes = total["duration"] / trips / 60

cards([
    ("Trajets enregistrés", number(trips), "Périmètre sélectionné", GOLD),
    ("Montant net enregistré", compact(net, currency=True), usd(net), TEAL),
    ("Prix moyen payé", usd(price),
     f"{number(paid_trips)} paiements positifs", NAVY),
    ("Distance moyenne", f"{number(mean_distance, 2)} mi",
     f"{number(mean_distance * 1.609344, 2)} km", NAVY),
    ("Durée moyenne", f"{number(mean_minutes, 1)} min",
     "Par trajet enregistré", GOLD),
])
st.caption(
    "Le montant net inclut les ajustements négatifs. Le prix moyen payé est "
    "calculé sur les paiements positifs Flex Fare, carte bancaire et espèces."
)

activity, geography, fares, airport_tab = st.tabs([
    "Activité & demande", "Flux & territoires", "Tarifs & paiements",
    "Aéroports",
])

# 1. Activité temporelle
with activity:
    # Le calendrier évite de confondre les journées hors mois source
    # (fichiers mensuels) avec une chute réelle de fréquentation.
    raw_daily = section("day").sort_values("pickup_date")
    raw_daily["pickup_date"] = pd.to_datetime(raw_daily["pickup_date"])
    selected_calendar = pd.DatetimeIndex([
        dt for month_value in sorted(selected_months)
        for dt in pd.date_range(
            str(month_value)[:7] + "-01",
            periods=pd.Period(str(month_value)[:7], freq="M").days_in_month,
        )
    ])
    daily = raw_daily.set_index("pickup_date").reindex(selected_calendar)
    for field in ("trips", "amount_cents"):
        daily[field] = daily[field].fillna(0)
    # Mois non consécutifs : interrompre les courbes entre périodes.
    plot_daily = daily.reindex(
        pd.date_range(selected_calendar.min(), selected_calendar.max())
    )
    plot_daily["amount"] = plot_daily["amount_cents"] / 100
    plot_daily = plot_daily.rename_axis("pickup_date").reset_index()
    left, right = st.columns(2, gap="medium")
    with left:
        show_chart(line_chart(plot_daily, "trips", NAVY),
                   "activity_daily_trips", "Trajets par jour de départ")
    with right:
        show_chart(line_chart(plot_daily, "amount", TEAL, is_money=True),
                   "activity_daily_amount", "Montant net quotidien (USD)")
    outside = raw_daily.loc[
        ~raw_daily["pickup_date"].isin(selected_calendar), "trips"
    ].sum()
    if outside:
        st.caption(
            f"Les courbes couvrent les dates de départ des mois "
            f"sélectionnés. {number(outside)} trajets à une date hors "
            f"de ces mois restent inclus dans les KPI et les synthèses."
        )

    hourly = section("hour").set_index("pickup_hour")["trips"]
    hourly = hourly.reindex(range(hours[0], hours[1] + 1), fill_value=0)
    peak = int(hourly.idxmax())
    counts = hourly.tolist()
    hourly_fig = go.Figure(go.Bar(
        x=list(hourly.index), y=counts,
        marker_color=[GOLD if int(h) == peak else NAVY for h in hourly.index],
        hovertemplate="%{x}:00<br>%{y:,.0f} trajets<extra></extra>",
    ))
    hourly_fig.update_xaxes(showgrid=False, dtick=1, title="Heure de départ")
    hourly_fig.update_yaxes(tickformat=".2s", rangemode="tozero")

    weekdays = ("Lun.", "Mar.", "Mer.", "Jeu.", "Ven.", "Sam.", "Dim.")
    weekday_average = (
        daily["trips"].groupby(daily.index.dayofweek).mean()
        .reindex(range(7), fill_value=0)
    )
    best_day = int(weekday_average.idxmax())
    day_fig = go.Figure(go.Bar(
        x=list(weekdays), y=weekday_average.tolist(),
        marker_color=[GOLD if i == best_day else NAVY for i in range(7)],
        hovertemplate="%{x}<br>%{y:,.0f} trajets/jour<extra></extra>",
    ))
    day_fig.update_xaxes(showgrid=False)
    day_fig.update_yaxes(tickformat=".2s", rangemode="tozero")
    left, right = st.columns([1.5, 1], gap="medium")
    with left:
        show_chart(
            hourly_fig, "activity_hours", "Fréquentation par heure", height=305
        )
    with right:
        show_chart(
            day_fig, "activity_weekdays",
            "Trajets moyens par jour de semaine", height=305,
        )
    weekday_detail = (
        f" Jour moyen le plus fréquenté : {weekdays[best_day]}"
        if weekday_average.max() > 0 else ""
    )
    insight(
        "Pic de demande observée :",
        f"{peak:02d} h — {number(hourly.max())} trajets "
        f"({number(hourly.max() / trips * 100, 1)} % du périmètre)."
        f"{weekday_detail}",
    )

    st.subheader("Comparaison mensuelle")
    monthly = section("month").sort_values("source_month").copy()
    monthly["days"] = monthly["source_month"].map(
        lambda v: pd.Period(str(v)[:7], freq="M").days_in_month
    )
    monthly["daily_trips"] = monthly["trips"] / monthly["days"]
    report = pd.DataFrame({
        "Mois": monthly["source_month"].map(month_label),
        "Trajets": monthly["trips"],
        "Trajets / jour calendaire": (
            monthly["daily_trips"].round(0).astype(int)
        ),
        "Montant net ($)": monthly["amount_cents"] / 100,
        "Prix moyen payé ($)": (
            monthly["paid_cents"] / 100
            / monthly["paid_trips"].where(monthly["paid_trips"] > 0)
        ).round(2),
    })
    st.dataframe(report, hide_index=True, width="stretch", column_config={
        "Montant net ($)": st.column_config.NumberColumn(format="%.2f"),
        "Prix moyen payé ($)": st.column_config.NumberColumn(format="%.2f"),
    })
    st.caption(
        "Le volume par jour calendaire permet de comparer des mois de "
        "longueurs différentes. Les totaux sont ceux des fichiers mensuels."
    )
    st.download_button(
        "Exporter la comparaison mensuelle (CSV)",
        data=report.to_csv(index=False).encode("utf-8-sig"),
        file_name="nyc_taxi_synthese.csv", mime="text/csv",
    )
    st.caption(
        "Les trajets observés renseignent l’activité réalisée, pas les "
        "demandes non satisfaites ni la disponibilité des taxis."
    )

# 2. Géographie : les zones TLC et les districts du modèle en flocon.
with geography:
    dep = section("departure")
    dep["label"] = dep["departure"].map(borough_label)
    arr = section("arrival")
    arr["label"] = arr["arrival"].map(borough_label)
    left, right = st.columns(2, gap="medium")
    with left:
        show_chart(
            ranked_chart(dep, "label", color=NAVY), "geo_departures",
            "Trajets par district de départ", height=355, horizontal=True,
        )
    with right:
        show_chart(
            ranked_chart(arr, "label", color=TEAL), "geo_arrivals",
            "Trajets par district d’arrivée", height=355, horizontal=True,
        )

    flows = section("flow").pivot_table(
        index="departure", columns="arrival",
        values="trips", aggfunc="sum", fill_value=0,
    )
    flows = flows.rename(index=borough_label, columns=borough_label)
    text = [
        [compact(v) if v else "·" for v in row] for row in flows.to_numpy()
    ]
    heatmap = go.Figure(go.Heatmap(
        z=flows.to_numpy(), x=flows.columns.tolist(),
        y=flows.index.tolist(), text=text,
        texttemplate="%{text}", textfont=dict(size=11, color=INK),
        colorscale=[
            [0, "#F7F9FB"], [.3, "#FCF2D0"],
            [.6, "#F4D66E"], [1, "#D6A31C"],
        ],
        colorbar=dict(title="Trajets", tickformat=".2s", thickness=10),
        hovertemplate=(
            "Départ : %{y}<br>Arrivée : %{x}<br>"
            "%{z:,.0f} trajets<extra></extra>"
        ),
        xgap=2, ygap=2,
    ))
    heatmap.update_xaxes(
        title="District d’arrivée", side="bottom",
        showgrid=False, tickangle=-25,
    )
    heatmap.update_yaxes(
        title="District de départ", autorange="reversed", showgrid=False
    )
    show_chart(
        heatmap, "geo_flows", "Matrice origine–destination", height=430
    )

    zones = section("zone").nlargest(5, "trips")
    zones["label"] = (
        zones["pickup_zone"] + " · "
        + zones["pickup_zone_id"].astype(int).astype(str)
    )
    show_chart(ranked_chart(zones, "label", color=NAVY), "geo_zones",
               "Top 5 des zones TLC de départ", height=310, horizontal=True)
    best = dep.loc[dep["trips"].idxmax()]
    insight(
        "Principal district de départ :",
        f"{best['label']} — {number(best['trips'])} trajets, "
        f"soit {number(best['trips'] / trips * 100, 1)} %.",
    )

# 3. Tarifs et paiements
with fares:
    rate = section("rate")
    rate["label"] = rate["rate"].map(rate_label)
    payment = section("payment")
    payment["label"] = payment["payment"].map(payment_label)
    left, right = st.columns(2, gap="medium")
    with left:
        show_chart(ranked_chart(rate, "label", color=NAVY), "fare_rates",
                   "Trajets par code tarifaire", height=355, horizontal=True)
    with right:
        show_chart(
            ranked_chart(payment, "label", color=TEAL), "fare_payments",
            "Répartition des modes de paiement", height=355, horizontal=True,
        )
    # Prix moyen limite aux paiements positifs (Flex Fare, carte, especes).
    rates_paid = rate.loc[rate["paid_trips"] > 0].copy()
    rates_paid["price_paid"] = (
        rates_paid["paid_cents"] / 100 / rates_paid["paid_trips"]
    )
    if not rates_paid.empty:
        show_chart(
            ranked_chart(
                rates_paid, "label", "price_paid", color=NAVY, currency=True
            ),
            "fare_price", "Prix moyen payé par code tarifaire",
            height=355, horizontal=True,
        )
        st.caption(
            "Moyenne des paiements positifs par tarif. "
            "Les catégories rares peuvent être peu représentatives."
        )
    tips = payment.loc[
        payment["payment"].isin(["Credit card", "Flex Fare"])
    ].dropna(subset=["avg_tip_pct"])
    if not tips.empty:
        show_chart(
            ranked_chart(tips, "label", "avg_tip_pct", color=TEAL,
                         percent=True),
            "fare_tips", "Part moyenne du pourboire enregistré",
            height=260, horizontal=True,
        )
        st.caption(
            "Pourboire enregistré sur le montant total positif, en moyenne "
            "par trajet. Les pourboires en espèces ne sont pas déclarés : on "
            "ne peut pas les comparer aux pourboires enregistrés par carte."
        )
    main_payment = payment.loc[payment["trips"].idxmax()]
    insight(
        "Mode de paiement principal :",
        f"{main_payment['label']} représente "
        f"{number(main_payment['trips'] / trips * 100, 1)} % "
        "des enregistrements filtrés.",
    )

# 4. Aéroports : volume, tarifs et temps de trajet par destination.
with airport_tab:
    airports = section("airport").sort_values("trips", ascending=False)
    st.subheader("Trajets à destination des aéroports")
    if airports.empty:
        st.info("Aucun trajet à destination d’un aéroport pour ce périmètre.")
    else:
        airport_count = int(airports["trips"].sum())
        top = airports.iloc[0]
        cards([
            ("Trajets vers les aéroports", number(airport_count),
             f"{number(100 * airport_count / trips, 1)} % du périmètre", GOLD),
            ("Première destination", top["airport"],
             f"{number(top['trips'])} trajets", NAVY),
            ("Durée moyenne",
             f"{number(airports['duration'].sum() / airport_count / 60, 1)}"
             " min",
             "Trajets vers les aéroports", TEAL),
        ], compact_grid=True)
        show_chart(
            ranked_chart(airports, "airport", color=TEAL), "airport_traffic",
            "Trajets par aéroport de destination", height=275, horizontal=True,
        )
        airport_summary = pd.DataFrame({
            "Aéroport": airports["airport"], "Trajets": airports["trips"],
            "Durée moyenne (min)": (
                airports["duration"] / airports["trips"] / 60
            ).round(2),
            "Montant net moyen ($)": (
                airports["amount_cents"] / 100 / airports["trips"]
            ).round(2),
            "Passagers moyens": pd.to_numeric(
                airports["avg_passengers"], errors="coerce"
            ).round(2),
        })
        st.dataframe(
            airport_summary, hide_index=True, width="stretch",
            column_config={
                "Montant net moyen ($)": st.column_config.NumberColumn(
                    format="%.2f"
                ),
            },
        )
        st.caption(
            "Le montant net moyen inclut les ajustements négatifs. "
            "Les passagers moyens sont calculés sur les trajets renseignés. "
            "Les statistiques concernent uniquement les arrivées aux "
            "aéroports."
        )
