# climabr-pipeline

Pipeline ETL para coleta diária de dados climáticos das capitais brasileiras via API Open-Meteo. Os dados são validados, transformados e persistidos em PostgreSQL, com backup em CSV e log de execução por arquivo. A orquestração é feita pelo Apache Airflow rodando em Docker.

---

## Arquitetura

```
Open-Meteo API
     │
     ▼
 extract()         — lê cidades.json, filtra ativas, chama a API por cidade
     │
     ▼
 transform()       — achata o JSON aninhado, traduz weathercode, adiciona timestamp
     │
     ▼
 validate()        — checa campos obrigatórios e intervalos válidos, loga warnings
     │
     ▼
  load()           — salva no PostgreSQL (fato_clima), CSV diário e log em arquivo
     │
     ├── PostgreSQL → tabela fato_clima
     ├── data/clima_YYYYMMDD.csv
     └── logs/pipeline_YYYYMMDD.log

Airflow DAG (pipeline_clima_br) orquestra as quatro etapas com schedule @daily.
```

---

## Estrutura de pastas

```
climabr-pipeline/
├── config/
│   └── cidades.json        # lista de cidades com lat/lon e flag "ativo"
├── dags/
│   └── dag_clima.py        # DAG do Airflow com TaskFlow API
├── data/                   # CSVs gerados diariamente (montado no container)
├── logs/                   # logs de execução diários (montado no container)
├── plugins/                # pasta exigida pelo Airflow (pode ficar vazia)
├── scripts/
│   └── pipeline.py         # funções extract, transform, validate, load, run_pipeline
├── docker-compose.yml
└── README.md
```

---

## Tecnologias

| Tecnologia | Versão | Uso |
|---|---|---|
| Python | 3.11 | linguagem principal |
| Apache Airflow | 2.9.1 | orquestração do pipeline |
| PostgreSQL | 15 | persistência dos dados climáticos |
| pandas | — | transformação e escrita de CSV |
| SQLAlchemy | — | conexão com o banco |
| requests | — | chamadas à Open-Meteo API |
| Docker / Compose | — | ambiente isolado e reproduzível |

API de dados: [Open-Meteo](https://open-meteo.com/) — gratuita, sem autenticação.

---

## Como rodar

### 1. Clone o repositório

```bash
git clone <url-do-repositorio>
cd climabr-pipeline
```

### 2. Crie as pastas e ajuste as permissões

O Airflow roda com UID 50000 dentro do container. As pastas de dados e logs precisam ser graváveis:

```bash
mkdir -p data logs plugins
sudo chown -R 50000:50000 data logs
```

### 3. Suba o banco e inicialize o Airflow

```bash
docker compose up airflow-init
```

Aguarde a mensagem `Admin user admin created` antes de continuar.

### 4. Suba o webserver e o scheduler

```bash
docker compose up -d webserver scheduler
```

### 5. Acesse a interface

Abra [http://localhost:8080](http://localhost:8080) e faça login com:

- **Usuário:** `admin`
- **Senha:** `admin`

### 6. Ative e execute o DAG

Na interface do Airflow, localize o DAG `pipeline_clima_br`, ative o toggle e clique em **Trigger DAG** para rodar manualmente.

---

## Adicionar ou desativar uma cidade

Edite `config/cidades.json`. Cada entrada segue o formato:

```json
{
    "nome": "Manaus",
    "estado": "Amazonas",
    "latitude": -3.12,
    "longitude": -60.02,
    "regiao": "Norte",
    "ativo": true
}
```

- `"ativo": false` — cidade ignorada na próxima execução, sem precisar remover o registro.
- Para adicionar uma cidade nova, inclua um objeto com os mesmos campos e `"ativo": true`.

A mudança entra em vigor na próxima execução do DAG — não é necessário reiniciar o Airflow.

---

## Variáveis de ambiente

| Variável | Padrão | Descrição |
|---|---|---|
| `DB_URL` | `postgresql://airflow:airflow@localhost:5432/airflow` | String de conexão usada pelo `pipeline.py` para salvar os dados climáticos. No Docker, o valor correto é `postgresql://airflow:airflow@postgres:5432/airflow`, já configurado no `docker-compose.yml`. |

Para sobrescrever em execução local:

```bash
export DB_URL="postgresql://usuario:senha@host:5432/banco"
python scripts/pipeline.py
```

---

## Exemplo de resultado

Após a primeira execução, consulte os dados no banco:

```bash
docker exec -it climabr-pipeline-postgres-1 psql -U airflow -d airflow
```

```sql
SELECT cidade, estado, regiao, temperatura, umidade, descricao_clima, coletado_em
FROM fato_clima
ORDER BY coletado_em DESC
LIMIT 10;
```

Saída esperada:

```
     cidade      |     estado      |  regiao  | temperatura | umidade |   descricao_clima    |       coletado_em
-----------------+-----------------+----------+-------------+---------+----------------------+------------------------
 São Paulo       | São Paulo       | Sudeste  |        22.1 |      78 | Parcialmente nublado | 2025-05-15 06:02:11
 Rio de Janeiro  | Rio de Janeiro  | Sudeste  |        26.4 |      85 | Chuva fraca          | 2025-05-15 06:02:12
 Manaus          | Amazonas        | Norte    |        31.0 |      88 | Tempestade           | 2025-05-15 06:02:13
```

---

## Como parar o ambiente

```bash
# Para os containers mantendo os dados
docker compose down

# Para e remove volumes (apaga o banco de metadados do Airflow)
docker compose down -v
```
