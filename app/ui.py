import os

import requests
import streamlit as st

import db

API_URL = os.environ.get("API_URL", "http://recommender:8000")
PUBLIC_API_URL = os.environ.get("PUBLIC_API_URL", "http://localhost:8000")
PERIODS = {"15 минут": "15 minutes", "1 час": "1 hour", "6 часов": "6 hours", "24 часа": "24 hours"}

st.set_page_config(page_title="Movie recommender", layout="wide")
st.title("Рекомендации фильмов")
st.caption(f"API: [{PUBLIC_API_URL}/docs]({PUBLIC_API_URL}/docs) (Swagger)")


@st.cache_resource
def get_conn():
    return db.connect()


def sql(text, params=None):
    conn = get_conn()
    try:
        return db.query(conn, text, params)
    except Exception:
        conn.rollback()
        raise


@st.cache_data
def movies():
    return sql("SELECT movie_id, title FROM movies ORDER BY title")


recs_tab, analytics_tab = st.tabs(["Рекомендации", "Аналитика"])

with recs_tab:
    user_id = st.number_input("ID пользователя", min_value=1, value=1, step=1)
    left, right = st.columns(2)

    with left:
        st.subheader("Топ-10 для пользователя")
        response = requests.get(f"{API_URL}/recommendations/{user_id}", timeout=10)
        if response.ok:
            data = response.json()
            st.write(f"Модель `{data['model_version']}`, фильмов в истории: {data['history_len']}")
            st.dataframe(data["items"], use_container_width=True, hide_index=True)
        else:
            st.error(response.text)

    with right:
        st.subheader("Последние просмотры")
        history = sql("""
            SELECT m.title, h.rating, 'history' AS source FROM ratings_history h JOIN movies m USING (movie_id)
            WHERE h.user_id = %(u)s
            UNION ALL
            SELECT m.title, e.rating, e.source FROM events e JOIN movies m USING (movie_id)
            WHERE e.user_id = %(u)s
        """, {"u": user_id}).tail(10).iloc[::-1]
        st.dataframe(history, use_container_width=True, hide_index=True)

    st.subheader("Отметить просмотр")
    catalog = movies()
    with st.form("watch"):
        title = st.selectbox("Фильм", catalog["title"])
        rating = st.slider("Оценка", 0.5, 5.0, 4.0, 0.5)
        if st.form_submit_button("Отправить в Kafka"):
            movie_id = int(catalog.loc[catalog["title"] == title, "movie_id"].iloc[0])
            response = requests.post(f"{API_URL}/events",
                                     json={"user_id": user_id, "movie_id": movie_id, "rating": rating}, timeout=10)
            if response.ok:
                st.success("Событие отправлено, обновите страницу через пару секунд")
            else:
                st.error(response.text)

with analytics_tab:
    period_label = st.selectbox("Период", list(PERIODS), index=1)
    period = PERIODS[period_label]
    versions = sql("SELECT version FROM model_versions ORDER BY published_at DESC")["version"].tolist()
    chosen = st.multiselect("Версии модели", versions, default=versions)
    source = st.radio("Источник событий", ["все", "simulator", "ui"], horizontal=True)

    filters = "received_at >= now() - %(period)s::interval AND model_version = ANY(%(versions)s)"
    params = {"period": period, "versions": chosen or [""], "source": source}
    if source != "все":
        filters += " AND source = %(source)s"

    totals = sql(f"""
        SELECT count(*) AS events, avg(hit_knn::int)::float AS hit_knn, avg(hit_popular::int)::float AS hit_popular,
               avg(latency_ms)::float AS latency_ms
        FROM events WHERE {filters}
    """, params).iloc[0]
    hit_knn, hit_popular = totals["hit_knn"] or 0, totals["hit_popular"] or 0
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("События", int(totals["events"]))
    c2.metric("Hit rate@10, item-kNN", f"{hit_knn:.1%}")
    c3.metric("Hit rate@10, популярное", f"{hit_popular:.1%}")
    c4.metric("Выигрыш kNN", f"x{hit_knn / hit_popular:.2f}" if hit_popular else "–")

    st.subheader("Hit rate@10 по минутам")
    by_minute = sql(f"""
        SELECT date_trunc('minute', received_at) AS minute,
               avg(hit_knn::int)::float AS "item-kNN", avg(hit_popular::int)::float AS "популярное"
        FROM events WHERE {filters} GROUP BY 1 ORDER BY 1
    """, params).set_index("minute")
    st.line_chart(by_minute)

    st.subheader("Самые рекомендуемые фильмы")
    top = sql("""
        SELECT m.title, count(*) AS shows
        FROM recommendations r, unnest(r.movie_ids) AS x(movie_id) JOIN movies m USING (movie_id)
        WHERE r.created_at >= now() - %(period)s::interval AND r.model_version = ANY(%(versions)s)
        GROUP BY 1 ORDER BY 2 DESC LIMIT 10
    """, params).set_index("title")
    st.bar_chart(top, horizontal=True)

    st.subheader("Последние события")
    st.dataframe(sql(f"""
        SELECT e.received_at, e.user_id, m.title, e.source, e.model_version, e.hit_knn, e.hit_popular
        FROM events e JOIN movies m USING (movie_id) WHERE {filters} ORDER BY e.event_id DESC LIMIT 20
    """, params), use_container_width=True, hide_index=True)