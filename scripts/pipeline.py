import json
import logging
import os
import time
from datetime import datetime
import pandas as pd
import requests
from sqlalchemy import create_engine

if not logging.root.handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  [%(levelname)s]  %(message)s",
        datefmt="%H:%M:%S",
    )
logger = logging.getLogger("pipeline")

# Códigos WMO usados pela Open-Meteo
WEATHERCODE_DESC = {
    0: "Céu limpo",
    1: "Predominantemente limpo",
    2: "Parcialmente nublado",
    3: "Nublado",
    45: "Névoa",
    48: "Névoa com geada",
    51: "Chuvisco fraco",
    53: "Chuvisco moderado",
    55: "Chuvisco intenso",
    61: "Chuva fraca",
    63: "Chuva moderada",
    65: "Chuva intensa",
    71: "Neve fraca",
    73: "Neve moderada",
    75: "Neve intensa",
    77: "Grãos de neve",
    80: "Pancadas de chuva fracas",
    81: "Pancadas de chuva moderadas",
    82: "Pancadas de chuva violentas",
    85: "Pancadas de neve fracas",
    86: "Pancadas de neve intensas",
    95: "Tempestade",
    96: "Tempestade com granizo fraco",
    99: "Tempestade com granizo intenso",
}

BASE_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_PARAMS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,apparent_temperature,weathercode"

CIDADES_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "cidades.json")

# No Docker o host do PostgreSQL é o nome do serviço, não localhost
DB_URL = os.getenv("DB_URL", "postgresql://airflow:airflow@localhost:5432/airflow")
DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")
LOGS_DIR = os.path.join(os.path.dirname(__file__), "..", "logs")

CAMPOS_OBRIGATORIOS = ["cidade", "temperatura", "umidade", "precipitacao", "vento"]


def extract(**kwargs):
    with open(CIDADES_PATH, encoding="utf-8") as f:
        cidades = json.load(f)

    cidades_ativas = [c for c in cidades if c.get("ativo")]

    logger.info("Coletando dados de %d cidades ativas", len(cidades_ativas))

    resultados = []
    for cidade in cidades_ativas:
        url = (
            f"{BASE_URL}"
            f"?latitude={cidade['latitude']}"
            f"&longitude={cidade['longitude']}"
            f"&current={CURRENT_PARAMS}"
        )
        try:
            resposta = requests.get(url, timeout=10)
            resposta.raise_for_status()
            dado = resposta.json()
            # A API não devolve metadados da cidade — injetados manualmente
            dado["cidade"] = cidade["nome"]
            dado["estado"] = cidade["estado"]
            dado["regiao"] = cidade["regiao"]
            resultados.append(dado)
        except Exception as e:
            logger.error("Falha ao coletar '%s': %s", cidade["nome"], e)

    logger.info("Extract concluído: %d/%d cidades coletadas", len(resultados), len(cidades_ativas))
    return resultados


def transform(resultados, **kwargs):
    registros = []
    for item in resultados:
        current = item["current"]
        registro = {
            "cidade": item["cidade"],
            "estado": item["estado"],
            "regiao": item["regiao"],
            "temperatura": current["temperature_2m"],
            "sensacao_termica": current["apparent_temperature"],
            "umidade": current["relative_humidity_2m"],
            "precipitacao": current["precipitation"],
            "vento": current["wind_speed_10m"],
            "weathercode": current["weathercode"],
            "descricao_clima": WEATHERCODE_DESC.get(current["weathercode"], "Desconhecido"),
            "coletado_em": datetime.now(),
        }
        registros.append(registro)
    return registros


def validate(registros, **kwargs):
    for registro in registros:
        cidade = registro.get("cidade", "<desconhecida>")

        for campo in CAMPOS_OBRIGATORIOS:
            if registro.get(campo) is None:
                logger.warning("Cidade '%s': campo '%s' ausente ou None", cidade, campo)

        temp = registro.get("temperatura")
        if temp is not None and not (-60 <= temp <= 60):
            logger.warning("Cidade '%s': temperatura fora do intervalo válido (%.1f°C)", cidade, temp)

        umidade = registro.get("umidade")
        if umidade is not None and not (0 <= umidade <= 100):
            logger.warning("Cidade '%s': umidade fora do intervalo válido (%s%%)", cidade, umidade)

        precipitacao = registro.get("precipitacao")
        if precipitacao is not None and precipitacao < 0:
            logger.warning("Cidade '%s': precipitação negativa (%s)", cidade, precipitacao)

        vento = registro.get("vento")
        if vento is not None and vento < 0:
            logger.warning("Cidade '%s': vento negativo (%s)", cidade, vento)

    # Registros com problemas são mantidos — descarte é decisão de quem consome
    return registros


def load(registros, **kwargs):
    hoje = datetime.now().strftime("%Y%m%d")
    horario = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    df = pd.DataFrame(registros)

    os.makedirs(DATA_DIR, exist_ok=True)
    csv_path = os.path.join(DATA_DIR, f"clima_{hoje}.csv")
    df.to_csv(csv_path, index=False)

    engine = create_engine(DB_URL)
    with engine.begin() as conn:
        df.to_sql("fato_clima", conn, if_exists="append", index=False)
    engine.dispose()

    os.makedirs(LOGS_DIR, exist_ok=True)
    log_path = os.path.join(LOGS_DIR, f"pipeline_{hoje}.log")
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(f"[{horario}] {len(registros)} registros salvos\n")

    logger.info("%d registros salvos em %s e no PostgreSQL", len(registros), csv_path)


def run_pipeline():
    logger.info("Pipeline iniciado")
    inicio = time.time()
    xcom = {}

    try:
        xcom["extract"] = extract()
    except Exception as e:
        logger.error("Falha no extract(): %s", e)
        return None

    try:
        xcom["transform"] = transform(xcom["extract"])
    except Exception as e:
        logger.error("Falha no transform(): %s", e)
        return None

    try:
        xcom["validate"] = validate(xcom["transform"])
    except Exception as e:
        # Falha na validação não interrompe o pipeline — só sinaliza
        logger.warning("Falha no validate(): %s — continuando mesmo assim", e)
        xcom["validate"] = xcom["transform"]

    try:
        load(xcom["validate"])
    except Exception as e:
        logger.error("Falha no load(): %s", e)

    logger.info("Pipeline concluído em %.1fs", time.time() - inicio)
    return xcom["validate"]


if __name__ == "__main__":
    run_pipeline()
