import streamlit as st
import sys
import os
import glob
import pandas as pd

# ===== ДИНАМИЧЕСКОЕ ДОБАВЛЕНИЕ ПУТЕЙ PYSPARK =====
spark_home = '/opt/spark'
python_path = os.path.join(spark_home, 'python')
py4j_zips = glob.glob(os.path.join(python_path, 'lib', 'py4j-*.zip'))
if py4j_zips:
    sys.path.insert(0, py4j_zips[0])
sys.path.insert(0, python_path)

# ===== НАСТРОЙКА СТРАНИЦЫ =====
st.set_page_config(page_title="Flight Analytics Dashboard", layout="wide")

# ===== ПУТЬ К DELTA =====
DELTA_PATH = "/app/streamlit_project/delta/silver/flights"

st.write("🔍 Начало загрузки...")

# ===== СОЗДАНИЕ SPARK SESSION =====
from pyspark.sql import SparkSession

@st.cache_resource
def get_spark():
    spark = SparkSession.builder \
    .appName("StreamlitDashboard") \
    .master("local[*]") \
    .config("spark.jars", "/app/streamlit_project/jars/delta-core_2.12-2.4.0.jar,/app/streamlit_project/jars/delta-storage-2.4.0.jar") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.defaultFS", "file:///") \
    .config("spark.sql.parquet.enableVectorizedReader", "false") \
    .getOrCreate()
    return spark

spark = get_spark()
st.write("✅ SparkSession создана")

# ===== ЗАГРУЗКА ДАННЫХ =====
@st.cache_data(ttl=5)
def load_data():
    st.write("⏳ Загрузка данных из Parquet...")
    try:
        if not os.path.exists(DELTA_PATH):
            st.warning("Папка с данными не найдена")
            return pd.DataFrame()
        df = spark.read.format("parquet").load(DELTA_PATH)   # <-- изменено
        st.write(f"✅ Загружено {df.count()} строк")
        return df.toPandas()
    except Exception as e:
        st.error(f"Ошибка загрузки: {e}")
        return pd.DataFrame()
        df = spark.read.format("parquet").load(DELTA_PATH)
        st.write(f"✅ Загружено {df.count()} строк")
        return df.toPandas()
    except Exception as e:
        st.error(f"Ошибка загрузки: {e}")
        return pd.DataFrame()

df = load_data()
st.write(f"✅ Загружено {len(df)} строк в Pandas")

if df.empty:
    st.warning("Данных нет. Запустите продюсера и дождитесь поступления сообщений.")
    st.stop()

st.write("Колонки:", df.columns.tolist())

# ===== ПРЕОБРАЗОВАНИЕ ВРЕМЕНИ =====
if 'processed_timestamp' in df.columns:
    df['processed_timestamp'] = pd.to_datetime(df['processed_timestamp'])
if 'scheduled_departure' in df.columns:
    df['scheduled_departure'] = pd.to_datetime(df['scheduled_departure'], unit='s')
if 'actual_departure' in df.columns:
    df['actual_departure'] = pd.to_datetime(df['actual_departure'], unit='s')

# ===== ЗАГОЛОВОК =====
st.title("✈️ Real-Time Flight Analytics Dashboard")

# ===== МЕТРИКИ =====
col1, col2, col3 = st.columns(3)
col1.metric("Всего рейсов", len(df))
col2.metric("Средняя задержка (мин)", f"{df['delay_minutes'].mean():.1f}" if 'delay_minutes' in df else "N/A")
col3.metric("Авиакомпаний", df['airline'].nunique() if 'airline' in df else 0)

# ===== ГРАФИК 1 =====
st.subheader("📊 Рейсы по авиакомпаниям")
if 'airline' in df:
    counts = df['airline'].value_counts().reset_index()
    counts.columns = ['airline', 'count']
    st.bar_chart(counts.set_index('airline'))

# ===== ГРАФИК 2 =====
st.subheader("⏱️ Средняя задержка по маршрутам (топ-10)")
if 'origin' in df and 'destination' in df and 'delay_minutes' in df:
    route_delay = df.groupby(['origin', 'destination'])['delay_minutes'].mean().reset_index()
    route_delay = route_delay.sort_values('delay_minutes', ascending=False).head(10)
    st.dataframe(route_delay)

# ===== ГРАФИК 3 =====
st.subheader("📌 Статусы рейсов в реальном времени")
if 'status' in df:
    status_counts = df['status'].value_counts().reset_index()
    status_counts.columns = ['status', 'count']
    st.bar_chart(status_counts.set_index('status'))

# ===== ТАБЛИЦА =====
st.subheader("🕒 Последние 20 рейсов")
if 'processed_timestamp' in df:
    st.dataframe(df.sort_values('processed_timestamp', ascending=False).head(20))

st.caption("🔄 Данные обновляются автоматически каждые 5 секунд")