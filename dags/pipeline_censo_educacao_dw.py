import os
import sys
import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import config
from extract import extract_data
from transform import transform_dim_escola, transform_dim_gestor, build_fato_gestao
from load import load_tables_to_postgres

# ----------------------------------------------------------------------
# Adiciona a pasta 'src' ao PYTHONPATH para que o Airflow consiga importar os módulos
# ----------------------------------------------------------------------
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
SRC_PATH = os.path.join(AIRFLOW_HOME, "src")

# Se estiver rodando localmente fora do container, pega o caminho relativo do projeto
if not os.path.exists(SRC_PATH):
    SRC_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "src"))

if SRC_PATH not in sys.path:
    sys.path.append(SRC_PATH)

# Importação dos módulos do projeto ETL
import config
from extract import extract_data
from transform import transform_dim_escola, transform_dim_gestor, build_fato_gestao
from load import load_tables_to_postgres


# ----------------------------------------------------------------------
# Configurações Padrão da DAG (Default Args)
# ----------------------------------------------------------------------
default_args = {
    'owner': 'pedro_data_eng',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


# ----------------------------------------------------------------------
# Funções envelopadas para as Tarefas (Task Callables)
# ----------------------------------------------------------------------
def task_extract(**kwargs):
    """Executa a etapa de extração dos CSVs brutos do INEP."""
    logging.info("[DAG] Executando Etapa de Extração...")
    
    # Chama o módulo de extração
    raw_dfs = extract_data(
        file_paths=config.FILES,
        delimiter=config.DELIMITER,
        encoding=config.ENCODING
    )
    
    # Como DataFrames não podem ser passados diretamente via XCom de forma nativa,
    # serializamos no repositório temporário do Airflow ou repassamos o dicionário
    # Em pipelines de produção com volumes massivos, salva-se em camada 'Stage/Bronze' no banco ou S3.
    # Aqui, para manter leveza, serializamos via Pickle/JSON ou salvamos em formato otimizado no disco:
    stage_path = os.path.join(AIRFLOW_HOME, "data", "stage")
    os.makedirs(stage_path, exist_ok=True)

    for key, df in raw_dfs.items():
        file_dest = os.path.join(stage_path, f"{key}_stage.parquet")
        df.to_parquet(file_dest, index=False)
        logging.info(f"[DAG] DataFrame '{key}' salvo temporariamente em: {file_dest}")

    return stage_path


def task_transform(**kwargs):
    """Lê os dados em Staging e aplica as transformações do Star Schema."""
    logging.info("[DAG] Executando Etapa de Transformação...")
    ti = kwargs['ti']
    stage_path = ti.xcom_pull(task_ids='extrair_dados_inep')

    # Releitura da Camada Bronze/Stage
    import pandas as pd
    df_escola = pd.read_parquet(os.path.join(stage_path, "escola_stage.parquet"))
    df_gestor = pd.read_parquet(os.path.join(stage_path, "gestor_stage.parquet"))
    df_matricula = pd.read_parquet(os.path.join(stage_path, "matricula_stage.parquet"))

    # Processamento Star Schema
    dim_escola = transform_dim_escola(df_escola)
    dim_gestor = transform_dim_gestor(df_gestor)
    fato_gestao = build_fato_gestao(df_matricula, dim_escola, dim_gestor)

    # Persiste na Camada Prata/Ouro temporária antes de subir pro Postgres
    gold_path = os.path.join(AIRFLOW_HOME, "data", "gold")
    os.makedirs(gold_path, exist_ok=True)

    dim_escola.to_parquet(os.path.join(gold_path, "dim_escola.parquet"), index=False)
    dim_gestor.to_parquet(os.path.join(gold_path, "dim_gestor.parquet"), index=False)
    fato_gestao.to_parquet(os.path.join(gold_path, "fato_gestao_infra.parquet"), index=False)

    logging.info("[DAG] Transformações Star Schema aplicadas com sucesso.")
    return gold_path


def task_load(**kwargs):
    """Carrega as tabelas transformadas no PostgreSQL DW."""
    logging.info("[DAG] Executando Etapa de Carga no PostgreSQL...")
    ti = kwargs['ti']
    gold_path = ti.xcom_pull(task_ids='transformar_star_schema')

    import pandas as pd
    tables_to_load = {
        'dim_escola': pd.read_parquet(os.path.join(gold_path, "dim_escola.parquet")),
        'dim_gestor': pd.read_parquet(os.path.join(gold_path, "dim_gestor.parquet")),
        'fato_gestao_infra': pd.read_parquet(os.path.join(gold_path, "fato_gestao_infra.parquet"))
    }

    # Carrega usando a função resiliente configurada no load.py
    load_tables_to_postgres(tables=tables_to_load, if_exists='replace')
    logging.info("[DAG] Carga no PostgreSQL concluída com sucesso!")


# ----------------------------------------------------------------------
# Definição do Grafo da DAG
# ----------------------------------------------------------------------
with DAG(
    dag_id='pipeline_censo_educacao_dw',
    default_args=default_args,
    description='Pipeline ETL de Censo Escolar para DW PostgreSQL (Perfil Gestor vs Infraestrutura)',
    schedule_interval='@monthly', # Executa mensalmente ou ajuste para None / '@yearly'
    catchup=False,
    tags=['educacao', 'inep', 'dw', 'postgres', 'pleno']
) as dag:

    extract_operator = PythonOperator(
        task_id='extrair_dados_inep',
        python_callable=task_extract
    )

    transform_operator = PythonOperator(
        task_id='transformar_star_schema',
        python_callable=task_transform
    )

    load_operator = PythonOperator(
        task_id='carregar_postgres_dw',
        python_callable=task_load
    )

    # Ordem de Execução (Dependencies)
    extract_operator >> transform_operator >> load_operator