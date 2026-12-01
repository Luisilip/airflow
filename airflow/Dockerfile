# =====================================================================
# Imagem oficial do Airflow + driver ODBC do SQL Server (não vem por
# padrão) + bibliotecas Python que as DAGs usam.
# =====================================================================
FROM apache/airflow:2.9.3-python3.11

USER root

# Driver ODBC 18 para SQL Server (repositório oficial da Microsoft)
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl gnupg2 apt-transport-https \
    && curl https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor > /usr/share/keyrings/microsoft-prod.gpg \
    && echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" \
       > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 unixodbc unixodbc-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

RUN pip install --no-cache-dir \
    pyodbc==5.1.0 \
    psycopg2-binary==2.9.9 \
    pandas==2.1.4 \
    numpy==1.26.4
    # pandas 2.1.4: versão compatível com o SQLAlchemy 1.4.x que já vem
    # dentro do Airflow 2.9.3. Sem pin de sqlalchemy: instalar a 2.0.x por
    # cima quebra o Airflow (erro "Annotated Declarative Table form" ao subir).
