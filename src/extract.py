import logging
import pandas as pd
from typing import Dict

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def extract_data(file_paths: Dict[str, str], delimiter: str, encoding: str) -> Dict[str, pd.DataFrame]:
    """
    Lê e extrai os arquivos CSV brutos do INEP.
    
    Returns:
        Dict[str, pd.DataFrame]: Dicionário com os DataFrames operacionais.
    """
    dataframes = {}
    for key, path in file_paths.items():
        logging.info(f"[Extract] Carregando arquivo: {path}")
        try:
            df = pd.read_csv(path, sep=delimiter, encoding=encoding)
            logging.info(f"[Extract] '{key}' carregado com sucesso. Total de registros: {len(df)}")
            dataframes[key] = df
        except FileNotFoundError:
            logging.error(f"[Extract] Erro: Arquivo não encontrado em {path}")
            raise
        except Exception as e:
            logging.error(f"[Extract] Erro inesperado ao ler {path}: {e}")
            raise
            
    return dataframes