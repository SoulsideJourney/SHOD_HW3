import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as f

OUTPUT_DIR = "/opt/airflow/data/output"

def save_csv(sdf, name: str):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    sdf.toPandas().to_csv(f"{OUTPUT_DIR}/{name}.csv", index=False)

def get_spark(app_name: str) -> SparkSession:
    return SparkSession.builder.appName(app_name).getOrCreate()


def load_from_file(spark: SparkSession, path: str):
    return (
        spark.read.option("header", True).option("inferSchema", True)
        # .option("sep", ";")
        .csv(path)
    )


def load_and_enrich_data():
    "Загрузка и обогащение данных"

    spark = get_spark("load_and_enrich_data")

    print("Загрузка данных")
    # bookings_df = load_from_file(spark, "/opt/airflow/data/bookings.csv")
    # clients_df = load_from_file(spark, "/opt/airflow/data/clients.csv")
    meal_plans_df = load_from_file(spark, "/opt/airflow/data/meal_plans.csv")
    bookings_df = load_from_file(spark, "/opt/airflow/data/bookings.csv").join(
        meal_plans_df, on="meal_plan_id", how="left"
    )
    print("Данные загружены")

    print("Обогащение данных")
    new_df = (
        bookings_df.withColumn(
            # Общее количество ночей
            "total_nights",
            f.col("weekend_nights") + f.col("week_nights"),
        )
        .withColumn(
            # Дата бронирования
            "booking_date",
            f.make_date(f.col("year"), f.col("month"), f.col("date")),
        )
        .withColumn(
            # Дата заезда
            "checkin_date",
            f.col("booking_date") + f.col("lead_time"),
        )
        .withColumn(
            # Дата выезда
            "checkout_date",
            f.col("checkin_date") + f.col("total_nights"),
        )
        .withColumn(
            # Общее количество гостей
            "total_guests",
            f.col("n_adults") + f.col("n_children"),
        )
        .withColumn(
            # Стоимость питания за ночь
            "meal_cost_per_night",
            f.col("n_adults") * f.col("price_per_adult")
            + f.col("n_children") * f.col("price_per_child"),
        )
        .withColumn(
            # Общая выручка
            "total_revenue",
            f.col("avg_room_price") * f.col("total_nights")
            + f.col("meal_cost_per_night") * f.col("total_nights")
            + f.col("car_parking_space") * f.col("total_nights"),
        )
        .withColumn(
            # Флаг отмены
            "is_canceled",
            f.when(f.col("status") == "Canceled", 1).otherwise(0),
        )
        .withColumn(
            # Флаг подтверждения
            "is_not_canceled",
            f.when(f.col("status") == "Not_Canceled", 1).otherwise(0),
        )
        .withColumn(
            # Год-месяц
            "year_month",
            f.date_format(f.col("booking_date"), "yyyy-MM"),
        )
    )

    new_df.select(
        "booking_date",
        "lead_time",
        "checkin_date",
        "total_nights",
        "checkout_date",
        "meal_cost_per_night",
        "total_revenue",
        "is_canceled",
        "is_not_canceled",
        "year_month",
    ).show(5)
    new_df.printSchema()
    new_df.select("status", "is_canceled", "is_not_canceled").show(10)

    new_df.write.mode("overwrite").parquet(
        "/opt/airflow/data/enriched_bookings"
    )
    spark.stop()


def query_1():
    """
    Запрос 1. Провести анализ средней продолжительности пребывания гостей
    в отеле для подтвержденных бронирований с выявлением трендов:
    """
    spark = get_spark("query_1")
    df = spark.read.parquet("/opt/airflow/data/enriched_bookings")

    # 1.1. Рассчитать среднее количество ночей для каждого месяца в разрезе
    # по годам.
    avg_nights_df = (
        df.filter(f.col("is_not_canceled") == 1)
        .groupBy("year", "month")
        .agg(f.round(f.avg("total_nights"), 2).alias("avg_nights"))
        .orderBy("year", "month")
    )

    save_csv(avg_nights_df, "q1_1_avg_nights_by_month")

    # 1.2. Рассчитать скользящее среднее за последние 3 месяца 
    # для каждого года.
    w = Window.partitionBy("year").orderBy("month").rowsBetween(-2, 0)
    moving_avg_df = avg_nights_df.withColumn(
        "moving_avg_3m", f.round(f.avg("avg_nights").over(w), 2)
    )
    save_csv(moving_avg_df, "q1_2_moving_avg")

    # 1.3. Вывести месяцы с максимальной и минимальной средней
    # продолжительностью за все время.
    max_row = (
    avg_nights_df.orderBy(f.col("avg_nights").desc()).limit(1)
        .withColumn("type", f.lit("max"))
    )
    min_row = (
        avg_nights_df.orderBy(f.col("avg_nights").asc()).limit(1)
        .withColumn("type", f.lit("min"))
    )
    extremes_df = max_row.union(min_row)
    save_csv(extremes_df, "q1_3_extremes")

    # 1.4. Рассчитать среднюю продолжительность бронирования в разрезе
    # типов номеров.
    room_types_df = load_from_file(spark, "/opt/airflow/data/room_types.csv")

    by_room_df = (
        df.filter(f.col("is_not_canceled") == 1)
        .join(room_types_df, on="room_type_id", how="left")
        .groupBy("room_type_id", "room_type")
        .agg(f.round(f.avg("total_nights"), 2).alias("avg_nights"))
        .orderBy("room_type_id")
    )

    save_csv(by_room_df, "q1_4_by_room")

with DAG(
    dag_id="shod_hw3_dag",
    schedule="@daily",
    description="DAG шага 1 домашнего задания 3 по СХОД",
    start_date=datetime(2026, 12, 1),
    catchup=False,
) as dag:

    load_data_task = PythonOperator(
        task_id="load_data_task", python_callable=load_and_enrich_data
    )

    load_data_task
