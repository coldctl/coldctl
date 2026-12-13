-- Disposable SQL Server qualification databases. Never run against a real server.
IF DB_ID(N'coldctl_test_source') IS NULL CREATE DATABASE coldctl_test_source;
IF DB_ID(N'coldctl_test_restore') IS NULL CREATE DATABASE coldctl_test_restore;
