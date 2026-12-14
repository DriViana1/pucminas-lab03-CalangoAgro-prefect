# Script de deploy do Prefect Worker

from pathlib import Path
from prefect import flow
from prefect.client.schemas.schedules import CronSchedule

if __name__ == "__main__":
    flow.from_source(
        source=str(Path(__file__).parent),
        entrypoint="flows/coleta.py:coleta_dados",
    ).deploy(
        name="clima-coleta",
        work_pool_name="lab_05",
        schedule=CronSchedule(cron="0 6 * * *", timezone="America/Sao_Paulo"),
        tags=["clima", "coleta"],
    )
    print("Deploy realizado com sucesso!")
    print("Acesse o Prefect UI para verificar o status do deploy.")

    flow.from_source(
        source=str(Path(__file__).parent),
        entrypoint="flows/indenizacao.py:indenizacao",
    ).deploy(
        name="clima-indenizacao",
        work_pool_name="lab_05",
        tags=["clima", "indenizacao"],
    )
    print("Deploy realizado com sucesso!")
    print("Acesse o Prefect UI para verificar o status do deploy.")