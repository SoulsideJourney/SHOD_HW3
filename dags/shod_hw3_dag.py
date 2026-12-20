from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession
from pyspark.sql import functions as f


def load_from_file(spark: SparkSession, path: str):
    return (
        spark.read.option("header", True).option("inferSchema", True)
        # .option("sep", ";")
        .csv(path)
    )

def load_and_enrich_data():
    spark = SparkSession.builder.appName("load_data").getOrCreate()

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

    new_df.write.mode("overwrite").parquet("/opt/airflow/data/enriched_bookings")
    spark.stop()

with DAG(
    dag_id="shod_hw3_dag",
    schedule="@daily",
    description="DAG шага 1 домашнего задания 3 по СХОД",
    start_date=datetime(2026, 12, 1),
    catchup=False
) as dag:

    # 1. Загрузка и обогащение данных
    load_data_task = PythonOperator(
        task_id="load_data_task",
        python_callable = load_and_enrich_data
    )

    load_data_task