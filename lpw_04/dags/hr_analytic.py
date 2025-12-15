"""
DAG для HR-аналитики
Вариант задания №5

Автор: Давидченко Антонина Сергеевна
Дата: 2025
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
import math

# Конфигурация по умолчанию для DAG
default_args = {
    'owner': 'student',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1)
}

# Создание DAG
dag = DAG(
    'hr_analytics',
    default_args=default_args,
    description='HR-аналитика работы в data scientists - вариант 5',
    schedule_interval=timedelta(days=1),
    catchup=False,
    tags=['etl', 'hr_analytics', 'kaggle', 'variant_5']
)






def extract_from_kaggle(**context):
    """
    Extract: Скачивание данных о президентах США с Kaggle
    """
    import os
    import shutil
    import kagglehub
    
    print("Начинаем извлечение данных о президентах США с Kaggle...")
    
    DATA_DIR = '/opt/airflow/dags/data'
    os.makedirs(DATA_DIR, exist_ok=True)
    
    kaggle_json_path = '/home/airflow/.kaggle/kaggle.json'
    if not os.path.exists(kaggle_json_path):
        raise FileNotFoundError(f"Файл kaggle.json не найден в {kaggle_json_path}.")
    print(f"kaggle.json найден в: {kaggle_json_path}")
    
    dataset_name = "arashnic/hr-analytics-job-change-of-data-scientists"
    print(f"Скачиваем датасет: {dataset_name}")
    

    path = kagglehub.dataset_download(dataset_name)
    
    
    print(f"Данные скачааны в: {path}")
    
    source_file = os.path.join(path, "aug_train.csv")
    dest_file = os.path.join(DATA_DIR, "aug_train.csv")
    shutil.copy2(source_file, dest_file)
    print(f"Файл скопирован в: {dest_file}")
    
    context['task_instance'].xcom_push(key='data_file_path', value=dest_file)
    print("Данные о президентах успешно извлечены с Kaggle")
    return dest_file













def load_raw_to_postgres(**context):
    """
    Load Raw: Загрузка сырых данных в PostgreSQL
    """

    import pandas as pd 

    print("Начинаем загрузку сырых данных в PostgreSQL...")
    data_file_path = context['task_instance'].xcom_pull(key='data_file_path', task_ids='extract_from_kaggle')

    df = pd.read_csv(data_file_path)
    print(f"Загружено {len(df)} записей из файла")

    postgres_hook = PostgresHook(postgres_conn_id='analytics_postgres')

    allowed_columns = [
        'experience',
        'city_development_index',
        'training_hours',
        'target',
        'education_level'
    ]

    df_clean = df[allowed_columns].copy()

    postgres_hook.run("DROP TABLE IF EXISTS raw_hr_analytics;")

    create_table_sql = """
    CREATE TABLE raw_hr_analytics (
        id SERIAL PRIMARY KEY,
        experience TEXT, 
        city_development_index float, 
        training_hours integer,
        target integer, 
        education_level TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    postgres_hook.run(create_table_sql)

    postgres_hook.insert_rows(
        table='raw_hr_analytics',
        rows=df_clean.values.tolist(),
        target_fields=list(df_clean.columns)
    )
    print(f"Успешно загружено {len(df_clean)} записей в raw_hr_analytics")


def transform_and_clean_data(**context):
    """
    Transform: Очистка данных, преобразование дат и обогащение для дашборда
    """
    import math
    import pandas as pd

    print("Начинаем очистку, трансформацию и обогащение данных...")
    postgres_hook = PostgresHook(postgres_conn_id='analytics_postgres')

    df = postgres_hook.get_pandas_df("SELECT * FROM raw_hr_analytics;")

    # Преобразовываем опыт из текста в числовой формат для дашборда
    def convert_exp(val):
        if val == '>20': return 21
        if val == '<1': return 0
        try:
            return int(val)
        except:
            return None

    df['experience_years'] = df['experience'].apply(convert_exp)

    # Добавление новых столбцов
    df['target'] = df['target'].astype(int)
    df['education_level_clean'] = df['education_level'].fillna("Unknown")

    df['city_index_group'] = pd.cut(
        df['city_development_index'],
        bins=[0, 0.4, 0.7, 1.0],
        labels=['low', 'medium', 'high'],
        include_lowest=True
    )

    df_clean = df[[
        'experience_years',
        'city_development_index',
        'training_hours',
        'target',
        'education_level_clean',
        'city_index_group'
    ]].copy()





    df_clean['training_hours'] = df_clean['training_hours'].clip(lower=0, upper=10000)
    
 
    df_clean['experience_years'] = df_clean['experience_years'].clip(lower=0, upper=50)
    

    df_clean['target'] = df_clean['target'].clip(lower=0, upper=1)
 
    df_clean['training_hours'] = df_clean['training_hours'].astype(int)
    df_clean['experience_years'] = df_clean['experience_years'].fillna(0).astype(int)
    df_clean['target'] = df_clean['target'].astype(int)




    postgres_hook.run("DROP TABLE IF EXISTS stg_hr_analytics CASCADE;")

    create_staging_table_sql = """
    CREATE TABLE stg_hr_analytics (
        id serial primary key,
        experience_years integer,
        city_development_index float,
        training_hours INTEGER,
        target INTEGER,
        education_level_clean TEXT,
        city_index_group text
    );
    """
    postgres_hook.run(create_staging_table_sql)

    postgres_hook.insert_rows(
        table='stg_hr_analytics',
        rows=df_clean.values.tolist(),
        target_fields=list(df_clean.columns)
    )
    print(f"Успешно загружено {len(df_clean)} обогащенных записей в stg_hr_analytics")



extract_task = PythonOperator(
    task_id='extract_from_kaggle',
    python_callable=extract_from_kaggle,
    dag=dag
)

load_raw_task = PythonOperator(
    task_id='load_raw_to_postgres',
    python_callable=load_raw_to_postgres,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform_and_clean_data',
    python_callable=transform_and_clean_data,
    dag=dag
)

create_datamart_task = PostgresOperator(
    task_id='create_datamart',
    postgres_conn_id='analytics_postgres',
    sql='datamart_variant_5.sql',
    dag=dag
)

extract_task >> load_raw_task >> transform_task >> create_datamart_task  