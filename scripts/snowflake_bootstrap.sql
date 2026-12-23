-- Run once as an administrator. Review grants before executing.
-- No account-wide access or paid service is provisioned by the Python CLI.
-- IF NOT EXISTS preserves existing warehouses: inspect type, size and suspension settings.
create warehouse if not exists RETAIL_WH
  warehouse_type = 'STANDARD' generation = '1'
  warehouse_size = 'XSMALL' auto_suspend = 60 auto_resume = true
  initially_suspended = true statement_timeout_in_seconds = 120;
create database if not exists RETAIL_DEV;
create schema if not exists RETAIL_DEV.RAW;
create schema if not exists RETAIL_DEV.ANALYTICS;
create role if not exists RETAIL_ENGINEER;
grant usage on warehouse RETAIL_WH to role RETAIL_ENGINEER;
grant usage on database RETAIL_DEV to role RETAIL_ENGINEER;
grant usage, create table, create stage on schema RETAIL_DEV.RAW to role RETAIL_ENGINEER;
grant usage, create table, create view on schema RETAIL_DEV.ANALYTICS to role RETAIL_ENGINEER;
-- Replace placeholders manually; configure key-pair authentication for this user.
-- grant role RETAIL_ENGINEER to user YOUR_USER;
-- Existing objects owned by other roles need explicit grants as appropriate.
