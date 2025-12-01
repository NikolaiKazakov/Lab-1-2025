import json
import io
import requests
import pandas as pd
from datetime import datetime, timedelta, date
from prefect import flow, task, get_run_logger
from minio import Minio
from clickhouse_connect import get_client

# Конфигурация
MINIO_ENDPOINT = "localhost:9010"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET_NAME = "raw-weather-data"

CH_HOST = "localhost"
CH_PORT = 8123
CH_USER = "default"
CH_PASSWORD = "" # По умолчанию пустой
CH_DB = "default"

# Telegram
TG_BOT_TOKEN = "8461253092:AAFxOnWOnBdULlkJF286DRViTAIa73sy5Iw"
TG_CHAT_ID = "369302228"

def get_clickhouse_client():
    return get_client(host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD, database=CH_DB)

def init_db():
    """Создает таблицы в ClickHouse, если их нет"""
    client = get_clickhouse_client()
    
    # Таблица почасовых данных
    client.command("""
    CREATE TABLE IF NOT EXISTS weather_hourly (
        city String,
        timestamp DateTime,
        temperature Float32,
        precipitation Float32,
        wind_speed Float32,
        wind_direction UInt16
    ) ENGINE = MergeTree() ORDER BY (city, timestamp)
    """)

    # Таблица дневной статистики
    client.command("""
    CREATE TABLE IF NOT EXISTS weather_daily (
        city String,
        date Date,
        temp_min Float32,
        temp_max Float32,
        temp_avg Float32,
        precip_total Float32
    ) ENGINE = MergeTree() ORDER BY (city, date)
    """)
    print("Таблицы ClickHouse проверены/созданы.")

# ТАСКИ
# EXTRACT
@task(retries=3, retry_delay_seconds=2, name="Прогноз на завтра")
def get_weather_tomorrow():
    logger = get_run_logger()
    
    cities = [
        {"name": "Москва", "lat": 55.75, "lon": 37.62},
        {"name": "Самара", "lat": 53.19, "lon": 50.10}
    ]

    lats = [str(city["lat"]) for city in cities]
    lons = [str(city["lon"]) for city in cities]

    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": ",".join(lats),
        "longitude": ",".join(lons),
        "hourly": "temperature_2m,precipitation,wind_speed_10m,wind_direction_10m",
        "timezone": "auto",
        "forecast_days": 2
    }

    response = requests.get(url, params=params)
    response.raise_for_status()
    data_list = response.json()
    
    if not isinstance(data_list, list):
        data_list = [data_list]

    # Добавляем имя города в сырые данные для удобства
    for i, item in enumerate(data_list):
        item['city_name'] = cities[i]['name']

    logger.info(f"Получены данные для {len(cities)} городов")
    return data_list

# LOAD
@task(name="Загрузка сырых данных в MinIO")
def save_weather_source(data: list):
    logger = get_run_logger()
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)
    
    if not client.bucket_exists(BUCKET_NAME):
        client.make_bucket(BUCKET_NAME)

    # Сохраняем отдельный JSON для каждого города
    today_str = date.today().isoformat()
    
    for item in data:
        city = item['city_name']
        object_name = f"{today_str}/{city}.json"
        
        # Конвертируем dict в bytes
        json_bytes = json.dumps(item, ensure_ascii=False).encode('utf-8')
        data_stream = io.BytesIO(json_bytes)
        
        client.put_object(
            BUCKET_NAME, object_name, data_stream, length=len(json_bytes), content_type="application/json"
        )
        logger.info(f"Saved {object_name} to MinIO")

# TRANSFORM
@task(name="Аггрегация дневных данных")
def agregate_daily(df: pd.DataFrame):
    # Добавляем колонку даты для группировки
    df['date'] = df['timestamp'].dt.date
    
    # Агрегация
    daily_df = df.groupby(['city', 'date']).agg(
        temp_min=('temperature', 'min'),
        temp_max=('temperature', 'max'),
        temp_avg=('temperature', 'mean'),
        precip_total=('precipitation', 'sum'),
        max_wind=('wind_speed', 'max') # Для уведомлений, но в БД weather_daily писать не просили (хотя полезно)
    ).reset_index()
    
    return daily_df

# LOAD
@task(name="Загрузка в таблицу weather_daily")
def load_weather_daily(daily_df: pd.DataFrame):
    logger = get_run_logger()
    client = get_clickhouse_client()

    daily_to_load = daily_df[['city', 'date', 'temp_min', 'temp_max', 'temp_avg', 'precip_total']]
    client.insert_df('weather_daily', daily_to_load)
    logger.info(f"Вставлено {len(daily_to_load)} строк в weather_daily")

# LOAD
@task(name="Отправка уведомления в TelegramBot")
def send_message(daily_df: pd.DataFrame):
    logger = get_run_logger()
    
    if not TG_BOT_TOKEN or TG_BOT_TOKEN == "ВАШ_TOKEN":
        logger.warning("Telegram токен не настроен, пропускаем уведомление.")
        return

    message_lines = ["🌤 <b>Прогноз на завтра:</b>\n"]
    
    for _, row in daily_df.iterrows():
        city = row['city']
        temp_range = f"{row['temp_min']:.1f}...{row['temp_max']:.1f}°C"
        precip = row['precip_total']
        max_wind = row['max_wind']
        
        line = f"📍 <b>{city}</b>: {temp_range}, Осадки: {precip:.1f}мм"
        
        # Предупреждения
        warnings = []
        if max_wind > 20:
            warnings.append(f"💨 Сильный ветер ({max_wind} км/ч)!")
        if precip > 10:
            warnings.append(f"☔ Сильный дождь!")
            
        if warnings:
            line += "\n   ⚠️ " + " ".join(warnings)
            
        message_lines.append(line)

    full_message = "\n".join(message_lines)
    
    # Отправка
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    try:
        resp = requests.post(url, json={
            "chat_id": TG_CHAT_ID,
            "text": full_message,
            "parse_mode": "HTML"
        })
        resp.raise_for_status()
        logger.info("Уведомление в Telegram отправлено.")
    except Exception as e:
        logger.error(f"Ошибка отправки в Telegram: {e}")

# TRANSFORM
@task(name="Нормализация почасовых значений")
def normalize_hourly(raw_data_list: list):
    logger = get_run_logger()
    all_rows = []
    
    tomorrow = date.today() + timedelta(days=1)
    tomorrow_str = tomorrow.isoformat()

    for item in raw_data_list:
        city = item['city_name']
        hourly = item['hourly']
        times = hourly['time']
        
        for i, t_str in enumerate(times):
            # t_str example: "2023-10-25T00:00"
            if t_str.startswith(tomorrow_str):
                row = {
                    'city': city,
                    'timestamp': datetime.fromisoformat(t_str),
                    'temperature': hourly['temperature_2m'][i],
                    'precipitation': hourly['precipitation'][i],
                    'wind_speed': hourly['wind_speed_10m'][i],
                    'wind_direction': hourly['wind_direction_10m'][i]
                }
                all_rows.append(row)
    
    df = pd.DataFrame(all_rows)
    logger.info(f"Сформирован DataFrame: {len(df)} строк на дату {tomorrow}")
    return df

# LOAD
@task(name="Загрузка в таблицу weather_hourly")
def load_weather_hourly(hourly_df: pd.DataFrame):
    logger = get_run_logger()
    client = get_clickhouse_client()
    
    client.insert_df('weather_hourly', hourly_df[['city', 'timestamp', 'temperature', 'precipitation', 'wind_speed', 'wind_direction']])
    logger.info(f"Вставлено {len(hourly_df)} строк в weather_hourly")

@flow(name="Weather ETL")
def weather_etl():
    # 1. Прогноз на завтра
    raw_data = get_weather_tomorrow()
    
    # Загрузка сырых данных в MinIO
    save_weather_source(raw_data)

    # Нормализация почасовых значений
    hourly_df = normalize_hourly(raw_data)

    # Загрузка в таблицу weather_hourly
    load_weather_hourly(hourly_df)

    # Аггрегация дневных данных
    daily_df = agregate_daily(hourly_df)
    
    # Загрузка в таблицу weather_daily
    load_weather_daily(daily_df)

    # Отправка уведомления в TelegramBot
    send_message(daily_df)


    


if __name__ == "__main__":
    init_db()
    weather_etl()