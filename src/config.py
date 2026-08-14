import os

DELIMITER = ';'
ENCODING = 'latin-1'

# Parâmetros do Banco de Dados PostgreSQL
POSTGRES_USER = os.getenv("POSTGRES_USER", "usuario_etl")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "senha_forte_etl")
POSTGRES_DB = os.getenv("POSTGRES_DB", "dw_educacao")

FILES = {
    'escola': os.path.join('data', 'Tabela_Escola_2025_V2.csv'),
    'gestor': os.path.join('data', 'Tabela_Gestor_Escolar_2025_v2.csv'),
    'matricula': os.path.join('data', 'Tabela_Matricula_2025_V2.csv')
}