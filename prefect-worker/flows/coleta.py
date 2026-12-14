from datetime import date

import pandas as pd
import requests
from prefect import flow, task, get_run_logger
from prefect.blocks.system import Secret

from storage import grava_resultado_dia


CAMINHO_ARQUIVO = "/opt/prefect/data/carteira.csv"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"

# Diferença de temperatura (°C) entre as fontes acima da qual o município
# é marcado como suspeito.
LIMIAR_SUSPEITO_C = 3.0

# Fração de municípios com falha acima da qual a coleta inteira falha.
LIMITE_FALHA = 0.20

@task(retries=2, retry_delay_seconds=5)
def ler_municipios_csv(caminho_arquivo: str) -> pd.DataFrame:
    """
    Lê a carteira de apólices do CSV.

    Args:
        caminho_arquivo (str): Caminho para o arquivo CSV.

    Returns:
        pd.DataFrame: DataFrame com uma linha por apólice.
    """
    print(f"Lendo arquivo CSV: {caminho_arquivo}")
    df_carteira = pd.read_csv(caminho_arquivo)
    print(f"Arquivo {caminho_arquivo} lido com sucesso.\nApólices lidas: {len(df_carteira)}")

    return df_carteira


@task(retries=2, retry_delay_seconds=5)
def extrai_municipios(df_carteira: pd.DataFrame) -> list[dict]:
    """
    Extrai cada município de forma única, mesmo que tenha várias apólices.

    Mantém as colunas necessárias para a coleta climática (município, uf,
    latitude, longitude) e remove as linhas duplicadas por município.

    Args:
        df_carteira (pd.DataFrame): DataFrame com uma linha por apólice.

    Returns:
        list[dict]: Lista de municípios únicos, um dicionário por município.
    """
    colunas = ["municipio", "uf", "latitude", "longitude"]

    df_municipios = (
        df_carteira[colunas]
        .drop_duplicates(subset="municipio")
        .reset_index(drop=True)
    )

    print(f"Municípios únicos extraídos: {len(df_municipios)}")

    return df_municipios.to_dict(orient="records")

@task(retries=2, retry_delay_seconds=5)
def _temp_open_meteo(lat: float, lon: float) -> dict:
    """Chuva acumulada (30 dias), previsão (7 dias) e temperatura atual."""
    resp = requests.get(
        OPEN_METEO_URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "past_days": 30,
            "forecast_days": 7,
            "daily": "precipitation_sum",
            "current": "temperature_2m",
            "timezone": "America/Sao_Paulo",
        },
        timeout=15,
    )
    if not resp.ok:
        raise RuntimeError(f"Open-Meteo respondeu {resp.status_code}: {resp.reason}")

    dados = resp.json()
    precip = dados["daily"]["precipitation_sum"]
    datas = dados["daily"]["time"]
    hoje = date.today().isoformat()

    # Divide a série diária em passado (acumulado 30 dias) e hoje+futuro
    # (previsão de 7 dias), usando a data de hoje como corte.
    passado = [p for d, p in zip(datas, precip) if d < hoje and p is not None]
    futuro = [p for d, p in zip(datas, precip) if d >= hoje and p is not None]

    return {
        "acumulado_30d_mm": round(sum(passado), 2),
        "previsao_7d_mm": round(sum(futuro), 2),
        "temp_open_meteo_c": dados["current"]["temperature_2m"],
    }

@task(retries=2, retry_delay_seconds=5)
def _temp_openweather(cidade: str, api_key: str) -> float:
    """Temperatura atual do OpenWeatherMap (units=metric → °C)."""
    resp = requests.get(
        OPENWEATHER_URL,
        params={
            "q": f"{cidade},BR",
            "appid": api_key,
            "units": "metric",
        },
        timeout=15,
    )
    if not resp.ok:
        # Não usamos resp.raise_for_status(): a mensagem dele inclui a URL
        # completa, com a API key, e ela apareceria nos logs da UI.
        raise RuntimeError(
            f"OpenWeatherMap respondeu {resp.status_code}: "
            f"{resp.json().get('message', resp.reason)}"
        )
    return resp.json()["main"]["temp"]


@task()
def captura_clima(municipio: dict) -> dict:
    """
    Captura o clima de um município nas duas fontes e marca se é suspeito.

    Args:
        municipio (dict): município, uf, latitude, longitude.

    Returns:
        dict: dados climáticos do município e status (ok/suspeito).
    """
    logger = get_run_logger()
    nome = municipio["municipio"]
    lat = float(municipio["latitude"])
    lon = float(municipio["longitude"])

    # Secret Block carregado em tempo de execução: a chave nunca fica no código.
    api_key = Secret.load("open-weather").get()

    meteo = _temp_open_meteo(lat, lon)
    temp_owm = _temp_openweather(nome, api_key)

    diff = abs(meteo["temp_open_meteo_c"] - temp_owm)
    suspeito = diff > LIMIAR_SUSPEITO_C
    if suspeito:
        logger.warning(
            f"Município SUSPEITO: {nome} — diferença de temperatura "
            f"{diff:.1f} °C entre as fontes (> {LIMIAR_SUSPEITO_C} °C)."
        )

    return {
        "municipio": nome,
        "uf": municipio["uf"],
        "acumulado_30d_mm": meteo["acumulado_30d_mm"],
        "previsao_7d_mm": meteo["previsao_7d_mm"],
        "temp_open_meteo_c": meteo["temp_open_meteo_c"],
        "temp_openweather_c": temp_owm,
        "diff_temp_c": round(diff, 2),
        "status": "suspeito" if suspeito else "ok",
    }


@flow(log_prints=True)
def coleta_dados(caminho_arquivo: str = CAMINHO_ARQUIVO) -> str:
    """
    Coleta o clima de cada município único em paralelo, tolera falhas
    pontuais e grava o resultado do dia para auditoria.

    Returns:
        str: data de referência (ISO), o único dado passado adiante.
    """
    logger = get_run_logger()
    data_ref = date.today().isoformat()

    df_carteira = ler_municipios_csv(caminho_arquivo)
    municipios_unicos = extrai_municipios(df_carteira)
    total = len(municipios_unicos)
    futuros = captura_clima.map(municipios_unicos, return_state=True)

    sucessos: list[dict] = []
    falhas: list[dict] = []
    for municipio, estado in zip(municipios_unicos, futuros):
        if estado.is_completed():
            sucessos.append(estado.result())
        else:
            nome = municipio["municipio"]
            falhas.append({"municipio": nome, "uf": municipio["uf"], "status": "falha"})
            logger.error(f"Município com FALHA na coleta: {nome}")

    fracao_falha = len(falhas) / total if total else 0
    logger.info(
        f"Resumo da Coleta: {len(sucessos)}/{total} ok, {len(falhas)} falhas "
        f"({fracao_falha:.0%})."
    )

    # Falha pontual não derruba a coleta; falha sistêmica (> 20%) derruba.
    if fracao_falha > LIMITE_FALHA:
        raise RuntimeError(
            f"{fracao_falha:.0%} dos municípios falharam (> {LIMITE_FALHA:.0%}): "
            "provável API fora do ar ou chave inválida. Coleta abortada."
        )

    # Resultado do dia gravado em storage compartilhado minio
    # worker, identificado pela data, para auditoria.
    # Inclui a carteira do dia: a decisão de indenização fica reproduzível
    # mesmo que a carteira mude depois, e a indenização não relê o CSV.
    resultado = {
        "data_referencia": data_ref,
        "municipios": sucessos,
        "falhas": falhas,
        "carteira": df_carteira.to_dict(orient="records"),
    }
    grava_resultado_dia(data_ref, "coleta", resultado)

    # Entre os pipelines trafega apenas a data de referência.
    return data_ref


if __name__ == "__main__":
    print(coleta_dados(CAMINHO_ARQUIVO))
