import os
import logging
import pandas as pd
from typing import Dict
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError

# Configuração de Logs
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


def get_db_engine() -> Engine:
    """
    Cria e retorna a Engine do SQLAlchemy para conexão com o PostgreSQL DW.
    Testa dinamicamente a conexão para funcionar em ambos os cenários:
    1. Dentro do Container Docker / Airflow
    2. Localmente via Terminal Windows / IDE
    """
    user = os.getenv("POSTGRES_USER", "usuario_etl")
    password = os.getenv("POSTGRES_PASSWORD", "senha_forte_etl")
    db_name = os.getenv("POSTGRES_DB", "dw_educacao")
    
    # Se uma URL completa de conexão for passada pelo Airflow / Env Var
    env_db_url = os.getenv("DATABASE_URL")
    if env_db_url:
        try:
            engine = create_engine(env_db_url, connect_args={'connect_timeout': 3})
            with engine.connect():
                logging.info("[Load] Conectado via DATABASE_URL do ambiente.")
                return engine
        except OperationalError:
            logging.warning("[Load] Falha ao conectar via DATABASE_URL. Testando fallbacks...")

    # Lista sequencial de tentativas de conexão (Docker Network vs Localhost)
    opcoes_conexao = [
        (os.getenv("POSTGRES_HOST", "postgres"), int(os.getenv("POSTGRES_PORT", 5432))), # Docker Network
        ("localhost", 5432),  # Local Windows (Porta padrão)
        ("localhost", 5433),  # Local Windows (Porta mapeada Docker)
        ("127.0.0.1", 5432),  # IPv4 Direto
        ("127.0.0.1", 5433)
    ]

    for host, port in opcoes_conexao:
        url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db_name}"
        try:
            test_engine = create_engine(
                url, 
                connect_args={'connect_timeout': 3},
                pool_pre_ping=True  # Verifica se a conexão está viva antes de usar
            )
            with test_engine.connect():
                logging.info(f"[Load] Conexão estabelecida com sucesso no PostgreSQL em '{host}:{port}/{db_name}'")
                return test_engine
        except OperationalError:
            continue

    raise ConnectionError(
        "[Load] ❌ Não foi possível conectar ao PostgreSQL DW em nenhum dos hosts/portas configurados. "
        "Verifique se o container do PostgreSQL está rodando."
    )


def load_tables_to_postgres(
    tables: Dict[str, pd.DataFrame], 
    schema: str = "public", 
    if_exists: str = "replace",
    chunksize: int = 10000
) -> None:
    """
    Persiste um dicionário de DataFrames no PostgreSQL Data Warehouse de forma idempotente e otimizada.

    Args:
        tables (Dict[str, pd.DataFrame]): Dicionário no formato {'nome_tabela': dataframe}.
        schema (str, optional): Esquema do banco de dados (ex: 'public', 'gold').
        if_exists (str, optional): Comportamento se a tabela existir ('replace', 'append'). Default 'replace'.
        chunksize (int, optional): Tamanho do lote para inserção performática.
    """
    engine = get_db_engine()

    logging.info(f"[Load] Iniciando carga de {len(tables)} tabelas no schema '{schema}'...")

    for table_name, df in tables.items():
        if df.empty:
            logging.warning(f"[Load] Tabela '{table_name}' está vazia. Ppulando carga.")
            continue

        try:
            logging.info(f"[Load] Gravando tabela '{table_name}' ({len(df)} registros)...")
            
            # Carga otimizada em lotes para tabelas grandes do INEP
            df.to_sql(
                name=table_name,
                con=engine,
                schema=schema,
                if_exists=if_exists,
                index=False,
                chunksize=chunksize,
                method="multi"  # Insere múltiplos valores por instrução SQL (MUITO mais rápido)
            )
            logging.info(f"[Load] ✓ Tabela '{table_name}' gravada com sucesso.")
            
        except Exception as e:
            logging.error(f"[Load] ❌ Erro ao gravar a tabela '{table_name}': {e}")
            raise