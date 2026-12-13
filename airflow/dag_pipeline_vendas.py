"""DAG de exemplo: orquestração do pipeline de vendas (Bronze → Silver → Gold).

Este arquivo é um **exemplo didático** de orquestração com Apache Airflow.
Os imports do Airflow são protegidos com try/except para o arquivo compilar
(e ser revisado) mesmo sem o Airflow instalado. Em um ambiente real:

- use o provider oficial do Databricks (DatabricksRunNowOperator ou
  DatabricksSubmitRunOperator) para disparar os notebooks/jobs;
- guarde credenciais em Connections/Variables do Airflow ou em um
  gerenciador de segredos — nunca no código;
- configure alertas (e-mail/Slack) em caso de falha e SLA por tarefa.
"""

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.empty import EmptyOperator
    from airflow.operators.python import PythonOperator

    AIRFLOW_DISPONIVEL = True
except ImportError:  # ambiente sem Airflow: apenas compilação/revisão
    DAG = None
    EmptyOperator = None
    PythonOperator = None
    AIRFLOW_DISPONIVEL = False


# ---------------------------------------------------------------------------
# Funções de exemplo das tarefas.
# Em produção, cada uma dispararia o job/notebook correspondente no
# Databricks (01_bronze, 02_silver, 03_gold) e aguardaria a conclusão.
# ---------------------------------------------------------------------------
def executar_bronze(**contexto) -> None:
    """Dispara a ingestão Bronze (exemplo)."""
    print("Bronze: ingestão bruta disparada (exemplo).")


def executar_silver(**contexto) -> None:
    """Dispara o tratamento Silver (exemplo)."""
    print("Silver: limpeza, tipagem e qualidade (exemplo).")


def executar_gold(**contexto) -> None:
    """Dispara a modelagem Gold (exemplo)."""
    print("Gold: star schema atualizado (exemplo).")


def validar_qualidade(**contexto) -> None:
    """Portão de qualidade: falha a DAG se a Silver reprovar demais.

    Exemplo conceitual: consultar a quarentena e comparar a taxa de
    rejeição com um limite. Se estourar, levantar exceção para a DAG
    falhar e alertar — melhor falhar alto do que publicar dado ruim.
    """
    print("Qualidade: taxa de rejeição dentro do limite (exemplo).")


def construir_dag():
    """Monta a DAG (retorna None se o Airflow não estiver instalado)."""
    if not AIRFLOW_DISPONIVEL:
        return None

    argumentos_padrao = {
        "owner": "engenharia_de_dados",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "email_on_failure": False,  # configure alertas no seu ambiente
    }

    with DAG(
        dag_id="pipeline_vendas_medalhao",
        description="Pipeline de vendas Bronze → Silver → Gold (exemplo)",
        schedule="0 6 * * *",  # diariamente às 06:00
        start_date=datetime(2026, 1, 1),
        catchup=False,
        default_args=argumentos_padrao,
        tags=["vendas", "databricks", "medalhao"],
    ) as dag:
        inicio = EmptyOperator(task_id="inicio")
        bronze = PythonOperator(task_id="bronze_ingestao",
                                python_callable=executar_bronze)
        silver = PythonOperator(task_id="silver_tratamento",
                                python_callable=executar_silver)
        qualidade = PythonOperator(task_id="validar_qualidade",
                                   python_callable=validar_qualidade)
        gold = PythonOperator(task_id="gold_modelagem",
                              python_callable=executar_gold)
        fim = EmptyOperator(task_id="fim")

        # Dependências: cada camada só roda se a anterior concluir,
        # e a Gold só é publicada após o portão de qualidade.
        inicio >> bronze >> silver >> qualidade >> gold >> fim

    return dag


# O Airflow descobre a DAG por esta variável de módulo.
dag = construir_dag()
