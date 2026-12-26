import json, os, time, uuid
from datetime import datetime
import pandas as pd, plotly.express as px, streamlit as st
from kafka import KafkaProducer
from sqlalchemy import create_engine, text

st.set_page_config("NYC Taxi, tarifs en direct", "🚕", layout="wide")
st.markdown("""<style>
.hero{background:#FFC21C;color:#17212B;padding:22px 28px 0;border-radius:6px}
.hero h1{margin:0;font-size:2.4rem;color:#17212B}
.check{height:16px;margin:14px -28px 0;background:repeating-conic-gradient(#17212B 0 25%,#FFC21C 0 50%) 0 0/16px 16px}
[data-testid=stMetric]{background:#fff;border-left:5px solid #FFC21C;padding:12px 16px}
</style><div class="hero"><h1>NYC Taxi : le tarif prédit en direct</h1>
Kafka, Spark Structured Streaming et Spark ML<div class="check"></div></div>""", unsafe_allow_html=True)
engine = create_engine(f"postgresql://taxi:{os.environ['PGPASSWORD']}@postgres/taxi")
Y, DARK = "#E8A900", "#17212B"

def q(sql, **p):
    try:
        return pd.read_sql(text(sql), engine, params=p)
    except Exception:
        return pd.DataFrame()

def show(fig):
    fig.update_layout(margin=dict(l=0, r=0, t=40, b=0))
    st.plotly_chart(fig, use_container_width=True)

live, hist, ml, sim = st.tabs(["Temps réel", "Historique", "Modèles", "Estimer une course"])
LATEST = "(SELECT DISTINCT ON (event_id) * FROM predictions ORDER BY event_id, processed_at DESC) p"

@st.fragment(run_every="5s")
def realtime():
    k = q(f"""SELECT count(*) n, avg(prediction) pred, avg(abs(prediction-fare_amount)) mae,
      sqrt(avg(power(prediction-fare_amount,2))) rmse,
      percentile_cont(0.5) WITHIN GROUP (ORDER BY processed_at-sent_at) lat FROM {LATEST}""")
    if k.empty or not k.n[0]:
        st.info("Aucune prédiction. Démarrez le service predict puis le producteur (voir le README).")
        return
    for col, label, val, fmt in zip(st.columns(5),
            ["Courses prédites", "Tarif moyen prédit", "MAE en direct", "RMSE en direct", "Délai médian"],
            [k.n[0], k.pred[0], k.mae[0], k.rmse[0], k.lat[0]],
            ["{:,.0f}", "{:.2f} $", "{:.2f} $", "{:.2f} $", "{:.1f} s"]):
        col.metric(label, fmt.format(val) if pd.notna(val) else "n/d")
    d = q(f"SELECT * FROM {LATEST} WHERE fare_amount BETWEEN 2.5 AND 200 ORDER BY processed_at DESC LIMIT 500")
    if d.empty:
        return
    a, b = st.columns(2)
    with a:
        f = px.scatter(d, x="fare_amount", y="prediction", title="Prix réel et prix prédit ($)",
                       color_discrete_sequence=[Y])
        f.add_shape(type="line", x0=0, y0=0, x1=d.fare_amount.max(), y1=d.fare_amount.max(), line_color=DARK)
        show(f)
    with b:
        show(px.histogram(d.assign(erreur=d.prediction - d.fare_amount), x="erreur", nbins=50,
             title="Distribution des erreurs ($)", color_discrete_sequence=[DARK]))
    st.dataframe(d.head(15)[["pickup_datetime", "pu", "do_id", "trip_distance", "fare_amount", "prediction"]],
                 use_container_width=True, hide_index=True)

with live:
    realtime()
with hist:
    h = q("SELECT * FROM kpi_hourly ORDER BY hour")
    z = q('SELECT z.zone, z.borough, k.trips, k.avg_fare FROM kpi_zones k JOIN zones z ON z.locationid=k.zone_id')
    if h.empty or z.empty:
        st.info("Lancez l’entraînement pour calculer les indicateurs.")
    else:
        for col, label, val in zip(st.columns(3), ["Courses analysées", "Tarif moyen", "Distance moyenne"],
                [f"{h.trips.sum():,}", f"{(h.avg_fare*h.trips).sum()/h.trips.sum():.2f} $",
                 f"{(h.avg_distance*h.trips).sum()/h.trips.sum():.2f} mi"]):
            col.metric(label, val)
        a, b = st.columns(2)
        with a:
            show(px.bar(h, x="hour", y="trips", title="Courses par heure", color_discrete_sequence=[Y]))
            show(px.line(h, x="hour", y="avg_fare", title="Tarif moyen par heure ($)", color_discrete_sequence=[DARK]))
        with b:
            show(px.bar(z.nlargest(10, "trips"), x="trips", y="zone", orientation="h",
                 title="10 zones de départ les plus actives", color_discrete_sequence=[Y]))
            show(px.bar(z.groupby("borough", as_index=False).trips.sum(), x="borough", y="trips",
                 title="Courses par arrondissement", color_discrete_sequence=[DARK]))
with ml:
    m = q("SELECT * FROM metrics")
    if m.empty:
        st.info("Aucun résultat : lancez l’entraînement.")
    else:
        v = m[(m.split == "validation") & ~m.model.str.contains("tuning")]
        show(px.bar(v, x="model", y=["rmse", "mae"], barmode="group", title="Comparaison sur la validation ($)",
             color_discrete_sequence=[Y, DARK]))
        st.subheader("Tuning et test final")
        st.dataframe(m, use_container_width=True, hide_index=True)
with sim:
    z = q("SELECT locationid, borough, zone FROM zones WHERE locationid<=263 ORDER BY borough, zone")
    if z.empty:
        st.info("Lancez le producteur une première fois pour charger les zones.")
    else:
        names = {r.locationid: f"{r.borough} : {r.zone}" for r in z.itertuples()}
        a, b = st.columns(2)
        pu = a.selectbox("Départ", names, format_func=names.get)
        do = b.selectbox("Arrivée", names, index=1, format_func=names.get)
        dist = a.slider("Distance estimée (miles)", 0.1, 40.0, 3.0)
        pax = b.slider("Passagers", 1, 6, 1)
        if st.button("Estimer le tarif", type="primary"):
            eid = "sim-" + uuid.uuid4().hex
            event = dict(event_id=eid, pickup_datetime=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                         sent_at=time.time(), trip_distance=dist, passenger_count=pax,
                         PULocationID=pu, DOLocationID=do, RatecodeID=1)
            p = KafkaProducer(bootstrap_servers="kafka:9092")
            p.send("taxi-trips", json.dumps(event).encode()); p.close()
            with st.spinner("Prédiction par Spark en cours"):
                for _ in range(30):
                    r = q("SELECT prediction FROM predictions WHERE event_id=:e", e=eid)
                    if not r.empty:
                        st.metric("Tarif estimé (hors pourboire et taxes)", f"{r.prediction[0]:.2f} $")
                        break
                    time.sleep(1)
                else:
                    st.warning("Pas de réponse en 30 s. Vérifiez que le service predict tourne.")
