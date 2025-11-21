# streamlit_dashboard/dashboard.py
import streamlit as st
from pymongo import MongoClient
import pandas as pd
import time

st.title("Real-Time Late Delivery Risk Dashboard")

client = MongoClient("mongodb://localhost:27017/")
collection = client["streaming"]["aggregates"]

while True:
    rows = list(collection.find().sort("_id", -1).limit(50))
    if rows:
        df = pd.DataFrame(rows)
        st.dataframe(df)
        st.bar_chart(df.set_index("Order Region")["avg_risk"])
    time.sleep(5)
