\getenv airflow_user AIRFLOW_DB_USER
\getenv airflow_password AIRFLOW_DB_PASSWORD
\getenv superset_user SUPERSET_DB_USER
\getenv superset_password SUPERSET_DB_PASSWORD

CREATE ROLE :"airflow_user" LOGIN PASSWORD :'airflow_password';
CREATE DATABASE airflow OWNER :"airflow_user";
CREATE ROLE :"superset_user" LOGIN PASSWORD :'superset_password';
CREATE DATABASE superset OWNER :"superset_user";
