"""The state of the chain, as the pipeline owner reads it.

Block: B3.
Lot: B3-R6.
Competency: B32-C4.
Covers: B32-EC4-03, B32-EC4-14.

The controls are B3-N9's own -- health.check(), what dag_watch runs every
five minutes (B32-L3) -- not a second set. fraud/dashboard.operations_view()
decides what is shown and in what order; this page only displays. It shows no
transaction: of the quarantine, the volume invariant reads batch_id and
line_no, and fd_dashboard holds neither payload nor reason_detail.
"""
import streamlit as st

import common
from fraud import dashboard

st.title("Contrôles d'exploitation")

settings = common.settings()
with common.connection() as conn:
    view = dashboard.operations_view(conn, settings)
    chain = dashboard.chain_view(conn, settings)

common.show(view["notices"])

for column, (label, value) in zip(st.columns(len(view["figures"])),
                                  view["figures"]):
    with column:
        st.metric(label, value)
st.caption(view["note"])

st.subheader("Contrôles")
st.dataframe(view["controls"], hide_index=True)

if view["runs"]:
    st.subheader("Dernières exécutions")
    st.dataframe(view["runs"], hide_index=True)

# B32-L3: the chain's speed, below its state.
st.subheader("Performance de la chaîne")
for column, (label, value) in zip(st.columns(len(chain["throughput"])),
                                  chain["throughput"]):
    with column:
        st.metric(label, value)
st.markdown("**Latence de bout en bout**")
st.dataframe(chain["latency"], hide_index=True)
if chain["durations"]:
    st.markdown("**Durée des exécutions**")
    st.dataframe(chain["durations"], hide_index=True)
st.caption(chain["note"])

# A connection of its own: the period is chosen here, after the tables above
# are drawn, and only the period chosen is read.
st.markdown("**Historique**")
labels = [label for label, _ in dashboard.HISTORY_PERIODS]
period = st.selectbox("Période", labels, index=dashboard.HISTORY_DEFAULT,
                      key="operations_history")
with common.connection() as conn:
    history = dashboard.history_view(conn, settings, period)
for title, spec in history["charts"]:
    st.markdown(title)
    st.vega_lite_chart(spec, use_container_width=True)
st.caption(history["note"])
