-- Can be run again, as test/mssql/init.sh runs it until it succeeds, also after a run that failed half way
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'testlogin')
    CREATE LOGIN [testlogin] WITH PASSWORD = 'Please_hide_me!'
IF NOT EXISTS (SELECT 1 FROM sys.server_principals WHERE name = 'testadmin')
    CREATE LOGIN [testadmin] WITH PASSWORD = 'Please_hide_me_too!'
IF DB_ID('work') IS NULL
    CREATE DATABASE [work] COLLATE Norwegian_100_CS_AS_SC_UTF8
GO
USE [work]
IF DATABASE_PRINCIPAL_ID('testuser') IS NULL
    CREATE USER [testuser] FOR LOGIN [testlogin]
IF DATABASE_PRINCIPAL_ID('Test') IS NULL
    CREATE ROLE [Test]
ALTER ROLE [Test] ADD MEMBER [testuser]
-- The tests' migrations, which create schemas and their tables, and grant Test access to them. They own what they
-- create, which lets them grant it. Nothing else, as the password is in the checkout: not db_owner, whose CONTROL of
-- the database would also let it create external data sources and streaming jobs that connect out of the container.
IF DATABASE_PRINCIPAL_ID('testadmin') IS NULL
    CREATE USER [testadmin] FOR LOGIN [testadmin]
GRANT CREATE SCHEMA, CREATE TABLE TO [testadmin]
GO
