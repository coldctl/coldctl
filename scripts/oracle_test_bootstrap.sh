#!/bin/bash
# Run inside a disposable gvenzl/oracle-free or oracle-xe container: create the second
# pluggable database the Oracle connector tests restore into. Never use on real servers.
set -euo pipefail
cdb="$1"      # FREE or XE
target="$2"   # FREEPDB2 or XEPDB2
data=/opt/oracle/oradata/$cdb
sqlplus -s / as sysdba <<SQL
WHENEVER SQLERROR EXIT FAILURE
CREATE PLUGGABLE DATABASE $target ADMIN USER pdbadmin IDENTIFIED BY "$ORACLE_PASSWORD"
  FILE_NAME_CONVERT=('$data/pdbseed/','$data/$target/');
ALTER PLUGGABLE DATABASE $target OPEN;
ALTER PLUGGABLE DATABASE $target SAVE STATE;
ALTER SESSION SET CONTAINER=$target;
CREATE TABLESPACE users DATAFILE '$data/$target/users01.dbf' SIZE 50M AUTOEXTEND ON;
ALTER DATABASE DEFAULT TABLESPACE users;
SQL
