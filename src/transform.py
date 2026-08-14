import logging
import pandas as pd
from typing import List

# Configuração de logs para acompanhar a execução do módulo
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


def select_and_impute_columns(df: pd.DataFrame, expected_cols: List[str], default_value: int = 0) -> pd.DataFrame:
    """
    Garante a seleção das colunas esperadas de forma defensiva.
    Se alguma coluna da lista não existir no DataFrame original, 
    ela é criada e preenchida com um valor padrão para evitar KeyError.
    """
    df_result = df.copy()
    missing_cols = [col for col in expected_cols if col not in df_result.columns]

    if missing_cols:
        logging.warning(
            f"[Transform] As seguintes colunas não foram encontradas no CSV e foram imputadas com '{default_value}': {missing_cols}"
        )
        for col in missing_cols:
            df_result[col] = default_value

    return df_result[expected_cols].copy()


def transform_dim_escola(df_escola: pd.DataFrame) -> pd.DataFrame:
    """Aplica limpeza, seleção defensiva e mapeamentos para construir a Dimensão Escola."""
    logging.info("[Transform] Construindo dim_escola...")

    cols_esperadas = [
        'CO_ENTIDADE', 'NO_ENTIDADE', 'SG_UF', 'CO_MUNICIPIO', 
        'TP_DEPENDENCIA', 'TP_LOCALIZACAO', 
        'IN_LABORATORIO_INFORMATICA', 'IN_INTERNET', 'IN_ACESSIBILIDADE'
    ]

    # Seleção defensiva contra KeyError
    dim = select_and_impute_columns(df_escola, cols_esperadas, default_value=0)

    # Normalização de tipos e tratamento de nulos
    dim['CO_ENTIDADE'] = pd.to_numeric(dim['CO_ENTIDADE'], errors='coerce')
    
    # Mapeamento de Domínios
    dep_map = {1: 'Federal', 2: 'Estadual', 3: 'Municipal', 4: 'Privada'}
    loc_map = {1: 'Urbana', 2: 'Rural'}

    dim['DS_DEPENDENCIA'] = dim['TP_DEPENDENCIA'].map(dep_map).fillna('Não Informado')
    dim['DS_LOCALIZACAO'] = dim['TP_LOCALIZACAO'].map(loc_map).fillna('Não Informado')

    # Feature Engineering: Pontuação de Infraestrutura (0 a 3)
    infra_cols = ['IN_LABORATORIO_INFORMATICA', 'IN_INTERNET', 'IN_ACESSIBILIDADE']
    dim[infra_cols] = dim[infra_cols].apply(pd.to_numeric, errors='coerce').fillna(0)
    
    dim['SCORE_INFRAESTRUTURA'] = dim[infra_cols].sum(axis=1)

    return dim


def transform_dim_gestor(df_gestor: pd.DataFrame) -> pd.DataFrame:
    """Aplica mapeamentos dos códigos de perfil e tipo de acesso do gestor."""
    logging.info("[Transform] Construindo dim_gestor...")

    cols_esperadas = ['CO_ENTIDADE', 'TP_CARGO_GESTOR', 'TP_CRITERIO_ACESSO', 'TP_ESCOLARIDADE']
    
    # Seleção defensiva
    dim = select_and_impute_columns(df_gestor, cols_esperadas, default_value=0)

    dim['CO_ENTIDADE'] = pd.to_numeric(dim['CO_ENTIDADE'], errors='coerce')

    acesso_map = {
        0: 'Não Informado / Sem Informação',
        1: 'Concurso Público',
        2: 'Indicação Política/Técnica',
        3: 'Eleição da Comunidade',
        4: 'Processo Seletivo Qualificado',
        5: 'Outros Métodos'
    }
    esc_map = {1: 'Fundamental', 2: 'Médio', 3: 'Ensino Superior', 4: 'Pós-Graduação'}

    dim['DS_CRITERIO_ACESSO'] = dim['TP_CRITERIO_ACESSO'].map(acesso_map).fillna('Não Informado')
    dim['DS_ESCOLARIDADE_GESTOR'] = dim['TP_ESCOLARIDADE'].map(esc_map).fillna('Não Informado')

    return dim


def build_fato_gestao(
    df_matricula: pd.DataFrame, 
    dim_escola: pd.DataFrame, 
    dim_gestor: pd.DataFrame
) -> pd.DataFrame:
    """Consolida as chaves e métricas na Tabela Fato."""
    logging.info("[Transform] Cruzando dimensões para criar a fato_gestao_infra...")

    cols_matricula_esperadas = ['CO_ENTIDADE', 'QT_MAT_BAS', 'QT_MAT_FUND', 'QT_MAT_MED', 'QT_MAT_ESP']
    df_mat_clean = select_and_impute_columns(df_matricula, cols_matricula_esperadas, default_value=0)

    # Garantia de casting numérico para a chave estrangeira do merge
    df_mat_clean['CO_ENTIDADE'] = pd.to_numeric(df_mat_clean['CO_ENTIDADE'], errors='coerce')

    # Preenchimento de métricas de alunos nulas com 0
    metric_cols = ['QT_MAT_BAS', 'QT_MAT_FUND', 'QT_MAT_MED', 'QT_MAT_ESP']
    df_mat_clean[metric_cols] = df_mat_clean[metric_cols].apply(pd.to_numeric, errors='coerce').fillna(0)

    # Junção das dimensões no modelo Star Schema
    fato = df_mat_clean.merge(
        dim_escola[['CO_ENTIDADE', 'SCORE_INFRAESTRUTURA', 'IN_INTERNET', 'IN_LABORATORIO_INFORMATICA']], 
        on='CO_ENTIDADE', 
        how='inner'
    ).merge(
        dim_gestor[['CO_ENTIDADE', 'TP_CRITERIO_ACESSO']], 
        on='CO_ENTIDADE', 
        how='inner'
    )

    logging.info(f"[Transform] fato_gestao_infra criada com sucesso. Total de registros: {len(fato)}")
    return fato