from prefect import flow, task, get_run_logger

from storage import grava_resultado_dia, le_resultado_dia


# Alerta: apólice perto do gatilho (até 20% acima) e com previsão seca.
MARGEM_ALERTA = 1.2          # limite <= acumulado <= 1,2 x limite
PREVISAO_SECA_MM = 5.0       # previsão de menos de 5 mm nos 7 dias


@task
def carrega_resultado_coleta(data_ref: str) -> dict:
    """
    Lê o resultado da coleta do dia, gravado pelo pipeline de coleta no minio.

    Devolve o clima indexado por município e a carteira do dia. A indenização
    não relê o CSV: usa a carteira congelada no resultado da coleta, para a
    decisão ficar reproduzível mesmo que a carteira mude depois.

    Municípios com falha entram marcados como status "falha" para que as
    apólices deles vão para conferência manual.
    """
    resultado = le_resultado_dia(data_ref, "coleta")

    clima_por_municipio: dict[str, dict] = {}
    for m in resultado.get("municipios", []):
        clima_por_municipio[m["municipio"]] = m
    for f in resultado.get("falhas", []):
        clima_por_municipio[f["municipio"]] = {
            "municipio": f["municipio"],
            "status": "falha",
        }

    return {
        "clima": clima_por_municipio,
        "carteira": resultado.get("carteira", []),
    }


@task
def decide_apolices(carteira: list[dict], clima: dict[str, dict]) -> dict:
    """
    Aplica as regras de decisão a cada apólice.

    - Conferência manual: município suspeito ou com falha (não gera nada mais).
    - Indenização: acumulado < limite  ->  valor_segurado * fator.
    - Alerta: limite <= acumulado <= 1,2 x limite e previsão < 5 mm nos 7 dias.
    """
    indenizacoes: list[dict] = []
    alertas: list[dict] = []
    conferencia_manual: list[dict] = []

    for apolice in carteira:
        municipio = apolice["municipio"]
        dados_clima = clima.get(municipio)

        # Município sem dados ou com falha/suspeito -> conferência manual.
        if dados_clima is None or dados_clima.get("status") in ("falha", "suspeito"):
            motivo = dados_clima.get("status") if dados_clima else "sem_dados"
            conferencia_manual.append({
                "apolice": apolice["apolice"],
                "municipio": municipio,
                "motivo": motivo,
            })
            continue

        acumulado = dados_clima["acumulado_30d_mm"]
        previsao = dados_clima["previsao_7d_mm"]
        limite = apolice["limite_chuva_mm"]

        if acumulado < limite:
            valor = round(apolice["valor_segurado"] * apolice["fator"], 2)
            indenizacoes.append({
                "apolice": apolice["apolice"],
                "municipio": municipio,
                "cultura": apolice["cultura"],
                "acumulado_30d_mm": acumulado,
                "limite_chuva_mm": limite,
                "valor_indenizacao": valor,
            })
        elif limite <= acumulado <= MARGEM_ALERTA * limite and previsao < PREVISAO_SECA_MM:
            alertas.append({
                "apolice": apolice["apolice"],
                "municipio": municipio,
                "cultura": apolice["cultura"],
                "acumulado_30d_mm": acumulado,
                "limite_chuva_mm": limite,
                "previsao_7d_mm": previsao,
            })

    return {
        "indenizacoes": indenizacoes,
        "alertas": alertas,
        "conferencia_manual": conferencia_manual,
    }


@flow(log_prints=True)
def indenizacao(data_ref: str) -> dict:
    """
    Calcula indenizações, alertas e conferência manual do dia.

    Disparado por uma Automation quando a coleta termina com sucesso. Recebe
    apenas a data de referência; os dados (clima e carteira) vêm do storage
    compartilhado, gravados pela coleta.
    """
    logger = get_run_logger()

    dados = carrega_resultado_coleta(data_ref)
    decisao = decide_apolices(dados["carteira"], dados["clima"])

    total_indeniz = sum(i["valor_indenizacao"] for i in decisao["indenizacoes"])
    logger.info(
        f"{len(decisao['indenizacoes'])} indenizações (R$ {total_indeniz:,.2f}), "
        f"{len(decisao['alertas'])} alertas, "
        f"{len(decisao['conferencia_manual'])} em conferência manual."
    )
    for i in decisao["indenizacoes"]:
        logger.info(
            f"INDENIZAÇÃO {i['apolice']} ({i['municipio']}): "
            f"R$ {i['valor_indenizacao']:,.2f} "
            f"(acumulado {i['acumulado_30d_mm']} < limite {i['limite_chuva_mm']} mm)"
        )
    for a in decisao["alertas"]:
        logger.warning(
            f"ALERTA {a['apolice']} ({a['municipio']}): "
            f"acumulado {a['acumulado_30d_mm']} mm perto do limite "
            f"{a['limite_chuva_mm']} mm, previsão {a['previsao_7d_mm']} mm."
        )

    # Decisão do dia gravada para auditoria, identificada pela data.
    resultado = {"data_referencia": data_ref, **decisao}
    grava_resultado_dia(data_ref, "indenizacao", resultado)

    return resultado


if __name__ == "__main__":
    import sys
    from datetime import date

    data = sys.argv[1] if len(sys.argv) > 1 else date.today().isoformat()
    print(indenizacao(data))
