-- =====================================================================
-- Necessário porque o Airflow roda dentro de um contêiner Linux (Docker),
-- e não tem como usar a autenticação integrada do Windows (trusted
-- connection) que vocês usavam no script Python anterior.
--
-- PRÉ-REQUISITO: o SQL Server precisa estar em modo de autenticação MISTO
-- (SQL Server and Windows Authentication), não só "Windows Authentication".
-- Para checar/trocar isso:
--   1. SSMS -> clique direito no servidor -> Properties -> Security
--   2. Marque "SQL Server and Windows Authentication mode"
--   3. OK, depois reinicie o serviço do SQL Server (igual fizemos antes
--      com o Configuration Manager) para a mudança valer.
-- Se preferirem fazer por T-SQL em vez da tela, rodem como administrador:
--   EXEC xp_instance_regwrite N'HKEY_LOCAL_MACHINE', N'Software\Microsoft\MSSQLServer\MSSQLServer', N'LoginMode', REG_DWORD, 2
-- e reiniciem o serviço do mesmo jeito.
-- =====================================================================

-- Rode isto conectado com seu usuário do Windows (que já é sysadmin,
-- lembra do grant_access.sql de antes?), no SSMS ou sqlcmd -E.

USE master;
GO

IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'airflow_user')
BEGIN
    -- Evite caracteres como # na senha: eles quebram a URL de conexão
    -- (o # é interpretado como delimitador de fragmento da URL).
    CREATE LOGIN airflow_user WITH PASSWORD = 'AirflowPass2026', CHECK_POLICY = OFF;
END
GO

USE AdventureWorks2016;
GO
IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'airflow_user')
BEGIN
    CREATE USER airflow_user FOR LOGIN airflow_user;
END
GO
ALTER ROLE db_datareader ADD MEMBER airflow_user;
GO

PRINT 'Login airflow_user criado e com permissão de leitura em AdventureWorks2016.';
