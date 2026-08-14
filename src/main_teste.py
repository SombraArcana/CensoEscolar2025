import logging
import config
from extract import extract_data
from transform import transform_dim_escola, transform_dim_gestor, build_fato_gestao
from load import load_tables_to_postgres

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def run_pipeline():
    logging.info("======= INICIANDO PIPELINE DE ENGENHARIA DE DADOS =======")

    # 1. Extração
    raw_dfs = extract_data(
        file_paths=config.FILES,
        delimiter=config.DELIMITER,
        encoding=config.ENCODING
    )

    # 2. Transformação (Star Schema)
    dim_escola = transform_dim_escola(raw_dfs['escola'])
    dim_gestor = transform_dim_gestor(raw_dfs['gestor'])
    fato_gestao = build_fato_gestao(raw_dfs['matricula'], dim_escola, dim_gestor)

    tables_to_load = {
        'dim_escola': dim_escola,
        'dim_gestor': dim_gestor,
        'fato_gestao_infra': fato_gestao
    }

    # 3. Carga no PostgreSQL DW
    load_tables_to_postgres(tables=tables_to_load, if_exists='replace')

    logging.info("======= PIPELINE EXECUTADO COM SUCESSO NO POSTGRESQL! =======")

if __name__ == '__main__':
    run_pipeline()