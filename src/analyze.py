import pandas as pd
from load import get_db_engine


def analisar_dw():
    """Conecta ao PostgreSQL DW e exibe um resumo das tabelas do Star Schema."""
    try:
        engine = get_db_engine()
        print("\n" + "=" * 60)
        print("📊 RELATÓRIO DE VALIDAÇÃO DO DATA WAREHOUSE (POSTGRESQL)")
        print("=" * 60)

        # 1. Validação de contagem de registros por tabela
        tabelas = ['dim_escola', 'dim_gestor', 'fato_gestao_infra']
        print("\n--- 1. CONTAGEM DE REGISTROS POR TABELA ---")
        for tab in tabelas:
            query_count = f"SELECT COUNT(*) AS total FROM {tab};"
            total = pd.read_sql(query_count, engine).iloc[0]['total']
            print(f"• Tabela '{tab}': {total:,} registros".replace(",", "."))

        # 2. Amostra da Fato cruzada com a Dimensão Gestor
        print("\n--- 2. ANÁLISE CRUZADA: MÉDIA DE INFRAESTRUTURA POR CRITÉRIO DE ACESSO DO GESTOR ---")
        query_analise = """
            SELECT 
                g."DS_CRITERIO_ACESSO" AS criterio_gestor,
                COUNT(f."CO_ENTIDADE") AS qtd_escolas,
                ROUND(AVG(f."SCORE_INFRAESTRUTURA")::numeric, 2) AS media_score_infra,
                SUM(f."IN_INTERNET") AS total_com_internet
            FROM fato_gestao_infra f
            JOIN dim_gestor g ON f."CO_ENTIDADE" = g."CO_ENTIDADE"
            GROUP BY g."DS_CRITERIO_ACESSO"
            ORDER BY qtd_escolas DESC;
        """
        df_resumo = pd.read_sql(query_analise, engine)
        print(df_resumo.to_string(index=False))

        # 3. Visualização das primeiras linhas da Fato
        print("\n--- 3. AMOSTRA DOS DADOS DA FATO (PRIMEIRAS 5 LINHAS) ---")
        df_amostra = pd.read_sql("SELECT * FROM fato_gestao_infra LIMIT 5;", engine)
        print(df_amostra.to_string(index=False))

        print("\n" + "=" * 60)
        print("✅ Leitura concluída com sucesso!")
        print("=" * 60)

    except Exception as e:
        print(f"\n❌ Erro ao ler dados do DW: {e}")


if __name__ == "__main__":
    analisar_dw()