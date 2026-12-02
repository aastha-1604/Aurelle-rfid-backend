import streamlit as st
import requests
import pandas as pd
import time

st.set_page_config(
    page_title="Jewellery Smart Inventory",
    layout="wide"
)

st.title("Jewellery Store")

st.subheader("Live Inventory")

API_URL = "http://127.0.0.1:8001/api/inventory"

placeholder = st.empty()

while True:

    try:

        response = requests.get(API_URL)

        inventory = response.json()

        with placeholder.container():

            if inventory:

                df = pd.DataFrame(inventory)

                st.metric(
                    "Articles Detected",
                    len(df)
                )

                st.dataframe(
                    df,
                    use_container_width=True
                )

            else:

                st.info("No jewellery detected.")

    except Exception:

        st.error("Backend is not running.")

    time.sleep(2)