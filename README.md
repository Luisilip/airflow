# Data Warehouse AdventureWorks — ETL Incremental com Apache Airflow (Trabalho Individual)

Reaproveita o contexto do Produto 1 (trabalho em grupo), mas desenvolvido
individualmente, trocando o ETL em script Python puro por um pipeline
orquestrado no **Apache Airflow**, dividido em **duas DAGs** encadeadas por
um Dataset.

## Estrutura

```
├── sql/
│   ├── 00_create_sql_login.sql       # login SQL Server p/ o Airflow acessar (container Linux)
│   ├── 01_ddl_star_schema.sql        # DDL do DW (fato + 7 dimensões)
│   ├── 02_populate_dim_date.sql      # carga da dimensão data
│   └── 03_kpi_queries.sql            # as 10 consultas de indicadores
├── airflow/
│   ├── Dockerfile                    # imagem Airflow + driver ODBC SQL Server
│   ├── docker-compose.yml            # Airflow em 1 container (SequentialExecutor)
│   └── dags/
│       ├── common.py                        # conexões (via Airflow Connections), SCD2, watermark, upsert
│       ├── dw_adventureworks_dimensions.py  # DAG 1: 6 dimensões
│       └── dw_adventureworks_fact.py        # DAG 2: fato (dispara sozinha ao fim da DAG 1)
├── diagrams/
│   └── star_schema.png               # diagrama do modelo estrela
├── docs/
│   └── dicionario_dados.md           # dicionário de dados do DW
├── .gitignore
└── README.md
```

## Por que duas DAGs em vez de uma só

As 6 dimensões não dependem umas das outras, mas a fato depende de todas
elas já estarem carregadas (precisa resolver as chaves substitutas). Em vez
de colocar as 7 tasks numa DAG só, eu separei em:

- **`dw_adventureworks_dimensions`**: carrega as 6 dimensões em paralelo e,
  ao final, uma task `dimensions_ready` sem trabalho real, que só existe
  para publicar um **Dataset** (`dw://adventureworks/dimensions_ready`).
- **`dw_adventureworks_fact`**: tem `schedule=[DIMENSIONS_READY]`, ou seja,
  o próprio Airflow dispara essa DAG sozinho assim que a DAG das dimensões
  terminar — sem sensor, sem polling, sem uma DAG precisar importar a outra.

A constante do Dataset fica em `common.py` (que não é uma DAG, só um módulo
de apoio) exatamente para evitar que o arquivo da fato precise importar o
arquivo das dimensões só para enxergar essa constante — isso faria o
Airflow processar o arquivo da DAG de dimensões duas vezes.

## Como as credenciais são guardadas (sem senha no projeto)

Nenhuma senha de banco fica em arquivo de código, `docker-compose.yml` ou
`.env` deste repositório. As credenciais ficam só dentro do metastore do
próprio Airflow, cadastradas como **Connections** pela interface, e o
código acessa cada uma pelo seu **Connection ID** (`conn_id`):

- `adventureworks_mssql` → aponta para o SQL Server de origem (OLTP)
- `dw_postgres` → aponta para o Data Warehouse (Postgres)

Em `common.py`, `get_mssql_engine()` e `get_postgres_engine()` chamam
`BaseHook.get_connection(conn_id)` e montam a engine do SQLAlchemy a partir
disso — o `conn_id` é só uma referência, não a senha.

## Como rodar

### 1. SQL Server: criar login de acesso
O Airflow roda num contêiner Linux, então a autenticação integrada do
Windows não funciona. É preciso habilitar o modo de autenticação misto
no SQL Server (SSMS → propriedades do servidor → Security) e depois rodar:
```powershell
sqlcmd -S tcp:localhost,1433 -E -C -i sql\00_create_sql_login.sql
```

### 2. PostgreSQL: criar o banco e as tabelas
```powershell
psql -U postgres -h localhost -c "CREATE DATABASE dw_adventureworks_airflow"
psql -U postgres -h localhost -d dw_adventureworks_airflow -f sql\01_ddl_star_schema.sql
psql -U postgres -h localhost -d dw_adventureworks_airflow -f sql\02_populate_dim_date.sql
```

### 3. Subir o Airflow (sem nenhuma senha no .env)
```powershell
cd airflow
docker compose up -d --build
```
A primeira vez demora alguns minutos (build da imagem + driver ODBC).
Acompanhe com `docker logs -f airflow` até aparecer `Listening at: http://0.0.0.0:8080`.

### 4. Cadastrar as duas Connections pela interface
Acesse http://localhost:8080 (usuário `admin`, senha `admin`) → **Admin → Connections → +**.

**Connection 1 — `adventureworks_mssql`** (SQL Server / AdventureWorks):
| Campo | Valor |
|---|---|
| Connection Id | `adventureworks_mssql` |
| Connection Type | Generic |
| Host | `host.docker.internal` |
| Schema | `AdventureWorks2016` |
| Login | `airflow_user` |
| Password | (a senha definida no passo 1) |

**Connection 2 — `dw_postgres`** (Postgres / Data Warehouse):
| Campo | Valor |
|---|---|
| Connection Id | `dw_postgres` |
| Connection Type | Postgres |
| Host | `host.docker.internal` |
| Schema | `dw_adventureworks_airflow` |
| Login | `postgres` |
| Password | (a senha do seu Postgres) |
| Port | `5432` |

Isso também pode ser feito via CLI (`airflow connections add ...`), mas
pela interface fica mais fácil de documentar/printar para o artigo —
inclusive é esse print (Connections cadastradas, sem mostrar a senha) que
serve como evidência de "como usei a ferramenta", sem precisar mostrar a
senha em lugar nenhum.

### 5. Disparar o pipeline
Ative a DAG `dw_adventureworks_dimensions` e dispare manualmente (▶). Ao
terminar, a DAG `dw_adventureworks_fact` dispara sozinha. Acompanhe o
grafo de tasks de cada uma pela própria interface — é daqui que saem os
prints para o artigo.

### 6. Validar os indicadores
```powershell
psql -U postgres -h localhost -d dw_adventureworks_airflow -f sql\03_kpi_queries.sql
```

## Estratégia de ETL incremental

Idêntica, em essência, à do Produto 1: watermark por `ModifiedDate`
(guardado em `dw.etl_control`), SCD Tipo 2 nas dimensões Cliente, Produto
e Vendedor (comparação por hash MD5 dos atributos), upsert simples nas
demais dimensões, e carga em lote (via `execute_values`) na fato. A
diferença é a orquestração: cada etapa é uma *task* do Airflow, com
dependências explícitas (as 6 dimensões precisam terminar antes da fato,
via Dataset), retries automáticos e observabilidade (logs e grafo) prontos
na própria ferramenta.

## Autor
[Nome do(a) aluno(a)] — trabalho individual — [Disciplina] — [Instituição]
