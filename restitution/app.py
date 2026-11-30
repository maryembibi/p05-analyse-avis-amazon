"""
P05 - Tableau de bord : termes caractéristiques et tendances de notation par produit.

Lit les extraits des tables gold Iceberg produits par lakehouse/exporter_restitution.sql
(dossier restitution/<lot>/). Aucun accès au cluster n'est nécessaire.

Lancement (depuis C:\\big_data_proj) :
    py -m pip install streamlit pandas altair
    py -m streamlit run restitution/app.py
"""
import glob
import os

import altair as alt
import pandas as pd
import streamlit as st

RACINE = os.path.dirname(os.path.abspath(__file__))
SEUIL_MOIS_FAIBLE = 5
CLASSES = ["Basses (1-2)", "Neutres (3)", "Hautes (4-5)"]

st.set_page_config(page_title="P05 - Avis Amazon Appliances", layout="wide")


def lire(lot, nom):
    fichiers = sorted(glob.glob(os.path.join(RACINE, lot, nom, "part-*.csv")))
    if not fichiers:
        return None
    return pd.concat((pd.read_csv(f, dtype={"parent_asin": str}) for f in fichiers), ignore_index=True)


@st.cache_data
def charger(lot):
    return {nom: lire(lot, nom) for nom in ("products", "top_terms", "month_metrics", "provenance")}


def nombre(n):
    return f"{int(n):,}".replace(",", " ")


lots = sorted(d for d in os.listdir(RACINE)
              if os.path.isdir(os.path.join(RACINE, d, "products")))
if not lots:
    st.error("Aucun extrait trouvé dans restitution/<lot>/. Lancer d'abord le pipeline (étape Iceberg + export).")
    st.stop()

# ------------------------------------------------------------------ BARRE LATÉRALE
st.sidebar.title("P05 - Paramètres")
lot = st.sidebar.selectbox("Lot de données", lots, index=len(lots) - 1,
                           help="Lot = part des produits retenue par hachage md5 de parent_asin.")
d = charger(lot)
produits, termes, mois = d["products"], d["top_terms"], d["month_metrics"]

seuil = st.sidebar.slider("Seuil d'avis minimum par produit", 1, 200, 20,
                          help="Choix pédagogique paramétrable : en dessous, la série n'est pas interprétée.")
montrer_faibles = st.sidebar.checkbox("Afficher aussi les produits sous le seuil", value=False)

liste = produits if montrer_faibles else produits[produits["review_count"] >= seuil]
liste = liste.sort_values(["review_count", "parent_asin"], ascending=[False, True])
if liste.empty:
    st.warning("Aucun produit ne dépasse ce seuil.")
    st.stop()

etiquettes = {r.parent_asin: f"{r.parent_asin} ({nombre(r.review_count)} avis)" for r in liste.itertuples()}
choix = st.sidebar.selectbox("Produit", list(etiquettes), format_func=etiquettes.get)

st.sidebar.markdown("---")
st.sidebar.caption(f"{nombre(len(produits))} produits dans le lot, dont "
                   f"{nombre((produits['review_count'] >= seuil).sum())} avec au moins {seuil} avis.")
if d["provenance"] is not None:
    with st.sidebar.expander("Provenance (snapshots Iceberg)"):
        st.dataframe(d["provenance"], hide_index=True)

# ------------------------------------------------------------------ EN-TÊTE PRODUIT
p = produits[produits["parent_asin"] == choix].iloc[0]
st.title(f"Produit {choix}")
st.caption(f"Corpus Amazon Reviews'23, catégorie Appliances - {lot} - "
           f"avis du {p.first_month} au {p.last_month}")

if p.review_count < seuil:
    st.warning(f"Effectif insuffisant : {p.review_count} avis (< {seuil}). "
               "Les termes et la tendance ne sont pas interprétables de façon robuste.")

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Avis", nombre(p.review_count))
c2.metric("Note moyenne", f"{p.rating_avg:.2f} / 5")
c3.metric("Notes basses (1-2)", f"{p.low_share:.0%}")
c4.metric("Notes neutres (3)", f"{p.neutral_share:.0%}")
c5.metric("Notes hautes (4-5)", f"{p.high_share:.0%}")

gauche, droite = st.columns([1, 1])

# ------------------------------------------------------------------ TERMES
with gauche:
    st.subheader("Termes caractéristiques (TF-IDF)")
    t = termes[termes["parent_asin"] == choix].sort_values("rang").head(10)
    if t.empty:
        st.info("Aucun terme ne passe le seuil de support pour ce produit.")
    else:
        graphe = alt.Chart(t).mark_bar(color="#3b6fb6").encode(
            x=alt.X("tfidf:Q", title="Poids TF-IDF"),
            y=alt.Y("term:N", sort=alt.SortField("rang", order="ascending"), title=None),
            tooltip=[alt.Tooltip("term", title="Terme"), alt.Tooltip("tf_raw", title="tf"),
                     alt.Tooltip("df", title="df"), alt.Tooltip("tfidf", title="TF-IDF")],
        ).properties(height=320)
        st.altair_chart(graphe, use_container_width=True)
        st.dataframe(t[["rang", "term", "tf_raw", "df", "tfidf"]].rename(columns={
            "rang": "Rang", "term": "Terme", "tf_raw": "Occurrences (tf)",
            "df": "Produits contenant le terme (df)", "tfidf": "TF-IDF"}), hide_index=True)
    st.caption("Termes fréquents dans ce produit mais rares dans les autres produits du lot "
               "(seuil de support indiqué dans la provenance). Ce sont des termes caractéristiques, "
               "pas une mesure de sentiment.")

# ------------------------------------------------------------------ TENDANCE
with droite:
    st.subheader("Tendance mensuelle de notation")
    m = mois[mois["parent_asin"] == choix].copy()
    m["mois"] = pd.to_datetime(m["review_month"] + "-01")
    complet = pd.DataFrame({"mois": pd.date_range(m["mois"].min(), m["mois"].max(), freq="MS")})
    m = complet.merge(m, on="mois", how="left")          # mois sans avis = absence (pas 0)
    m["effectif"] = m["review_count"].fillna(0).astype(int)
    m["statut"] = m["effectif"].apply(lambda n: "sans avis" if n == 0 else
                                      ("effectif faible" if n < SEUIL_MOIS_FAIBLE else "suffisant"))
    axe_x = alt.X("mois:T", title=None, axis=alt.Axis(format="%Y-%m"))

    ligne = alt.Chart(m).mark_line(point=True, color="#3b6fb6").encode(
        x=axe_x,
        y=alt.Y("rating_avg:Q", title="Note moyenne", scale=alt.Scale(domain=[1, 5])),
        tooltip=[alt.Tooltip("mois:T", format="%Y-%m", title="Mois"),
                 alt.Tooltip("effectif", title="Avis"),
                 alt.Tooltip("rating_avg:Q", format=".2f", title="Note moyenne")],
    ).properties(height=200)
    barres = alt.Chart(m[m["effectif"] > 0]).mark_bar().encode(
        x=axe_x,
        y=alt.Y("effectif:Q", title="Nombre d'avis"),
        color=alt.Color("statut:N", title=None,
                        scale=alt.Scale(domain=["suffisant", "effectif faible"],
                                        range=["#9aa5b1", "#e0a030"])),
        tooltip=[alt.Tooltip("mois:T", format="%Y-%m", title="Mois"), alt.Tooltip("effectif", title="Avis")],
    ).properties(height=130)
    st.altair_chart(alt.vconcat(ligne, barres).resolve_scale(x="shared"), use_container_width=True)
    n_faibles = int((m["statut"] == "effectif faible").sum())
    n_vides = int((m["statut"] == "sans avis").sum())
    st.caption(f"Mois sans avis : {n_vides} (laissés vides, pas comptés comme note nulle). "
               f"Mois à effectif faible (< {SEUIL_MOIS_FAIBLE} avis) : {n_faibles}, en orange. "
               "Une évolution ne prouve pas l'effet d'une action commerciale.")

    st.subheader("Polarité de notation")
    pol = pd.DataFrame({"classe": CLASSES, "part": [p.low_share, p.neutral_share, p.high_share]})
    st.altair_chart(alt.Chart(pol).mark_bar().encode(
        x=alt.X("part:Q", axis=alt.Axis(format="%"), title="Part des avis"),
        y=alt.Y("classe:N", sort=CLASSES, title=None),
        color=alt.Color("classe:N", legend=None,
                        scale=alt.Scale(domain=CLASSES, range=["#c0504d", "#9aa5b1", "#4f8a5b"])),
        tooltip=[alt.Tooltip("classe", title="Classe"), alt.Tooltip("part:Q", format=".1%", title="Part")],
    ).properties(height=150), use_container_width=True)
    st.caption("Classes issues des étoiles déclarées (polarité de notation), pas une prédiction de sentiment.")

# ------------------------------------------------------------------ VUE D'ENSEMBLE
st.subheader(f"Vue d'ensemble : produits avec au moins {seuil} avis")
top3 = (termes[termes["rang"] <= 3].sort_values(["parent_asin", "rang"])
        .groupby("parent_asin")["term"].apply(", ".join).rename("termes"))
vue = (produits[produits["review_count"] >= seuil].join(top3, on="parent_asin")
       .sort_values(["review_count", "parent_asin"], ascending=[False, True]))
st.dataframe(vue[["parent_asin", "review_count", "rating_avg", "low_share", "high_share",
                  "first_month", "last_month", "termes"]].rename(columns={
    "parent_asin": "Produit", "review_count": "Avis", "rating_avg": "Note moyenne",
    "low_share": "Part notes basses", "high_share": "Part notes hautes",
    "first_month": "Premier mois", "last_month": "Dernier mois", "termes": "3 termes caractéristiques"}),
    hide_index=True, use_container_width=True)

st.caption("Limites : corpus Amazon Appliances uniquement ; TF-IDF relatif au lot analysé ; "
           "identifiants utilisateurs jamais affichés ; seuils pédagogiques paramétrables.")
