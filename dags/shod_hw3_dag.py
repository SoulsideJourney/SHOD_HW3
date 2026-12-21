import functools
import os
from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as f

OUTPUT_DIR = "/opt/airflow/data/output"
EMPTY_QUERIES = []


def save_csv(sdf, name: str):
    """
    Сохранение данных в файл
    """
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    pandas_df = sdf.toPandas()

    # Для шага 3
    if pandas_df.empty:
        print(f"[НЕТ ДАННЫХ] Запрос {name}: результат пустой")
        EMPTY_QUERIES.append(name)
    else:
        print(f"[OK] Запрос {name}: строк {len(pandas_df)}")
    pandas_df.to_csv(f"{OUTPUT_DIR}/{name}.csv", index=False)


def fail_on_empty(func):
    """
    Декоратор, который очищает список перед запуском функции
    и падает после неё, если список не пуст
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        EMPTY_QUERIES.clear()
        func(*args, **kwargs)
        if EMPTY_QUERIES:
            raise AirflowFailException(
                "Нет данных в запросах: " + ", ".join(EMPTY_QUERIES)
            )

    return wrapper


def get_spark(app_name: str) -> SparkSession:
    "Получение Spartk-сессии"
    return SparkSession.builder.appName(app_name).getOrCreate()


def load_from_file(spark: SparkSession, path: str):
    """
    Загрузка файлов из исходных данных
    """
    return (
        spark.read.option("header", True).option("inferSchema", True).csv(path)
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


@fail_on_empty
def query_1():
    """
    Запрос 1. Провести анализ средней продолжительности пребывания гостей
    в отеле для подтвержденных бронирований с выявлением трендов:
    """
    print("Выполняется запрос 1")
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
        avg_nights_df.orderBy(f.col("avg_nights").desc())
        .limit(1)
        .withColumn("type", f.lit("max"))
    )
    min_row = (
        avg_nights_df.orderBy(f.col("avg_nights").asc())
        .limit(1)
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
    spark.stop()


@fail_on_empty
def query_2():
    """
    Запрос 2. Определить месяцы с наибольшим процентом отмененных бронирований
    в 2025 году. Рассчитать ТОП-3 месяца с указанием номера месяца, общего
    количества броней, количества отмен, процента отмен.
    """
    print("Выполняется запрос 2")
    spark = get_spark("query_2")
    df = spark.read.parquet("/opt/airflow/data/enriched_bookings")

    top_cancel_df = (
        df.filter(f.col("year") == 2025)
        .groupBy("month")
        .agg(
            f.count("*").alias("total_bookings"),
            f.sum("is_canceled").alias("canceled_bookings"),
        )
        .withColumn(
            "cancel_pct",
            f.round(
                f.col("canceled_bookings") / f.col("total_bookings") * 100, 2
            ),
        )
        .orderBy(f.col("cancel_pct").desc(), f.col("month"))
        .limit(3)
    )

    save_csv(top_cancel_df, "q2_top3_cancel_months_2025")
    spark.stop()


@fail_on_empty
def query_3():
    """
    Запрос 3. Изучить динамику изменения среднего времени ожидания между датой
    бронирования и фактической датой заезда (Lead Time) для подтвержденных
    бронирований:
    """

    print("Выполняется запрос 3")
    spark = get_spark("query_3")
    df = spark.read.parquet("/opt/airflow/data/enriched_bookings")

    # 3.1. Рассчитать средний Lead Time для каждого месяца в разрезе по годам.
    lead_by_month_df = (
        df.filter(f.col("is_not_canceled") == 1)
        .groupBy("year", "month")
        .agg(f.round(f.avg("lead_time"), 2).alias("avg_lead_time"))
        .orderBy("year", "month")
    )
    save_csv(lead_by_month_df, "q3_1_avg_lead_time_by_month")

    # 3.2. Рассчитать статистику Lead Time для каждого рыночного сегмента.
    lead_by_segment_df = (
        df.filter(f.col("is_not_canceled") == 1)
        .groupBy("market_segment")
        .agg(
            f.count("*").alias("bookings"),
            f.round(f.avg("lead_time"), 2).alias("avg_lead_time"),
            f.min("lead_time").alias("min_lead_time"),
            f.max("lead_time").alias("max_lead_time"),
            f.round(f.stddev("lead_time"), 2).alias("stddev_lead_time"),
            f.median("lead_time").alias("median_lead_time"),
        )
        .orderBy("market_segment")
    )
    save_csv(lead_by_segment_df, "q3_2_lead_time_stats_by_segment")

    spark.stop()


@fail_on_empty
def query_4():
    """
    Запрос 4. Построить детализированный отчет по средней выручке от
    подтвержденных бронирований в формате сводной таблицы с итоговыми строками:
    """

    print("Выполняется запрос 4")
    spark = get_spark("query_4")
    df = spark.read.parquet("/opt/airflow/data/enriched_bookings")

    # 4.1 Рассчитать среднюю выручку для каждого месяца в разрезе каждого года.
    avg_revenue_df = (
        df.filter(f.col("is_not_canceled") == 1)
        .groupBy("year", "month")
        .agg(f.avg("total_revenue").alias("avg_revenue"))
        .orderBy("year", "month")
    )
    save_csv(avg_revenue_df, "q4_1_avg_revenue")

    # 4.2 Сформировать PIVOT-таблицу, где строки = годы, столбцы =
    # месяцы (1–12), значения = средняя выручка за месяц.
    months = list(range(1, 13))
    confirmed_df = df.filter(f.col("is_not_canceled") == 1)

    by_year_df = (
        confirmed_df.groupBy("year")
        .pivot("month", months)
        .agg(f.avg("total_revenue"))
        .withColumn("year", f.col("year").cast("string"))
    )

    total_df = (
        confirmed_df.groupBy()
        .pivot("month", months)
        .agg(f.avg("total_revenue"))
        .withColumn("year", f.lit("Total"))
    )

    pivot_df = by_year_df.unionByName(total_df).orderBy("year")
    save_csv(pivot_df, "q4_2_pivot_df")

    spark.stop()


@fail_on_empty
def query_5():
    """
    Запрос 5. Провести анализ наиболее ценных постоянных гостей отеля
    с точки зрения генерации выручки и их доли в общем доходе:
    """

    print("Выполняется запрос 5")
    spark = get_spark("query_5")
    df = spark.read.parquet("/opt/airflow/data/enriched_bookings")

    # 5.1. Рассчитать общее количество бронирований и общую выручку
    # по постоянным гостям (repeated_guest = 1).
    total_bookings_df = (
        df.filter(f.col("repeated_guest") == 1)
        .filter(f.col("is_not_canceled") == 1)
        .agg(
            f.count("ID").alias("total_bookings"),
            f.sum("total_revenue").alias("total_revenue"),
        )
    )
    save_csv(total_bookings_df, "q5_1_total_bookings")

    confirmed_df = df.filter(f.col("is_not_canceled") == 1)

    all_revenue = confirmed_df.agg(f.sum("total_revenue")).collect()[0][0]
    mean_revenue = confirmed_df.agg(f.mean("total_revenue")).collect()[0][0]
    median_revenue = confirmed_df.agg(f.median("total_revenue")).collect()[0][
        0
    ]

    top5_df = confirmed_df.orderBy(f.col("total_revenue").desc()).limit(5)

    # 5.2. Вывести топ-5 бронирований с наибольшей выручкой и их долю.
    top_bookings_df = top5_df.withColumn(
        "revenue_share",
        f.round(f.col("total_revenue") / all_revenue * 100, 4),
    ).select("ID", "client_ID", "total_revenue", "revenue_share")
    save_csv(top_bookings_df, "q5_2_top_bookings_df")

    # 5.3. Сравнить выручку у топ-5 со средними и медианными значениями.
    revenue_compare_df = (
        top5_df.withColumn("mean_revenue", f.lit(mean_revenue))
        .withColumn("median_revenue", f.lit(median_revenue))
        .withColumn(
            "ratio_to_mean", f.round(f.col("total_revenue") / mean_revenue, 4)
        )
        .withColumn(
            "ratio_to_median",
            f.round(f.col("total_revenue") / median_revenue, 4),
        )
        .select(
            "ID",
            "client_ID",
            "total_revenue",
            "mean_revenue",
            "median_revenue",
            "ratio_to_mean",
            "ratio_to_median",
        )
    )
    save_csv(revenue_compare_df, "q5_3_revenue_compare")

    spark.stop()


@fail_on_empty
def query_6():
    """
    Запрос 6. Построить полный ежедневный отчет о занятости отеля, включая
    дни с нулевой загрузкой, с расчетом процента заполняемости:
    """

    print("Выполняется запрос 6")
    spark = get_spark("query_6")
    df = spark.read.parquet("/opt/airflow/data/enriched_bookings")

    # 6.1. Рассчитать минимальную и максимальную дату в данных.
    date_range_df = df.agg(
        f.min("checkin_date").alias("min_date"),
        f.max("checkout_date").alias("max_date"),
    )
    save_csv(date_range_df, "q6_1_date_range")

    #min_date,max_date
    #2022-01-02,2026-12-12

    # 6.2. Сгенерировать таблицу, которая будет состоять из всех дат
    # с 2022-01-01 по 2026-12-12.
    calendar_df = spark.range(1).select(
        f.explode(
            f.sequence(
                f.to_date(f.lit("2022-01-01")),
                f.to_date(f.lit("2026-12-12")),
            )
        ).alias("date")
    )
    save_csv(calendar_df, "q6_2_calendar")

    # 6.3. Рассчитать количества гостей на каждый день, заполнив пустые дни,
    # то есть для дней без гостей проставить значение 0.
    stays_df = (
        df.filter(f.col("is_not_canceled") == 1)
        .filter(f.col("total_nights") > 0)
        .select(
            f.explode(
                f.sequence(
                    f.col("checkin_date"),
                    f.date_sub(f.col("checkout_date"), 1),
                )
            ).alias("date"),
            "total_guests",
        )
    )

    guests_per_day_df = stays_df.groupBy("date").agg(
        f.sum("total_guests").alias("guests")
    )

    daily_guests_df = (
        calendar_df.join(guests_per_day_df, on="date", how="left")
        .withColumn("guests", f.coalesce(f.col("guests"), f.lit(0)))
        .orderBy("date")
    )
    save_csv(daily_guests_df, "q6_3_daily_guests")

    # 6.4. Рассчитать процент загрузки для каждого дня, если известно,
    # что общая вместимость отеля 300 человек.
    HOTEL_CAPACITY = 300

    occupancy_df = daily_guests_df.withColumn(
        "occupancy_pct",
        f.round(f.col("guests") / HOTEL_CAPACITY * 100, 2),
    )
    save_csv(occupancy_df, "q6_4_occupancy")

    # 6.5. Рассчитать агрегированные показатели за весь период. Детали: среднее
    # количество гостей в день; средний процент загрузки; максимальное
    # и минимальное количество гостей; количество полностью пустых дней.
    summary_df = occupancy_df.agg(
        f.round(f.avg("guests"), 2).alias("avg_guests"),
        f.round(f.avg("occupancy_pct"), 2).alias("avg_occupancy_pct"),
        f.max("guests").alias("max_guests"),
        f.min("guests").alias("min_guests"),
        f.sum(f.when(f.col("guests") == 0, 1).otherwise(0)).alias(
            "empty_days"
        ),
    )
    save_csv(summary_df, "q6_5_summary")

    # 6.6. Вывести дни с максимальной и минимальной загрузкой: топ-5 дней
    # с наибольшей загрузкой и топ-5 дней с наименьшей загрузкой
    # (кроме пустых).
    non_empty_df = occupancy_df.filter(f.col("guests") > 0)

    top_busy_df = non_empty_df.orderBy(f.col("guests").desc(), "date").limit(5)
    save_csv(top_busy_df, "q6_6_top5_busiest")

    top_quiet_df = non_empty_df.orderBy(f.col("guests").asc(), "date").limit(5)
    save_csv(top_quiet_df, "q6_6_top5_quietest")

    spark.stop()


def report_status(**context):
    """
    Отчёт о выполнении задач для шага 4
    """

    dag_run = context["dag_run"]
    bad = [
        f"{ti.task_id}: {ti.state}"
        for ti in dag_run.get_task_instances()
        if ti.task_id != "report_status_task" and ti.state != "success"
    ]
    if bad:
        msg = "DAG завершился НЕУСПЕШНО. Проблемные задачи: " + "; ".join(bad)
        print(msg)
        # Падаем, чтобы было видно в гриде Airflow
        raise AirflowFailException(msg)
    print("DAG выполнен успешно: все задачи завершились без ошибок")


with DAG(
    dag_id="shod_hw3_dag",
    schedule="@daily",
    description="DAG домашнего задания 3 по СХОД",
    start_date=datetime(2026, 12, 1),
    catchup=False,
) as dag:

    load_data_task = PythonOperator(
        task_id="load_data_task", python_callable=load_and_enrich_data
    )

    query_1_task = PythonOperator(
        task_id="query_1_task", python_callable=query_1
    )

    query_2_task = PythonOperator(
        task_id="query_2_task", python_callable=query_2
    )

    query_3_task = PythonOperator(
        task_id="query_3_task", python_callable=query_3
    )

    query_4_task = PythonOperator(
        task_id="query_4_task", python_callable=query_4
    )

    query_5_task = PythonOperator(
        task_id="query_5_task", python_callable=query_5
    )

    query_6_task = PythonOperator(
        task_id="query_6_task", python_callable=query_6
    )

    report_status_task = PythonOperator(
        task_id="report_status_task",
        python_callable=report_status,
        trigger_rule="all_done",
    )

    (
        load_data_task
        >> query_1_task
        >> query_2_task
        >> query_3_task
        >> query_4_task
        >> query_5_task
        >> query_6_task
        >> report_status_task
    )
