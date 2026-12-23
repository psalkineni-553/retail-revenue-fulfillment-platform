# Learning checkpoints

Do these yourself before listing a skill as hands-on project experience.

1. Explain order grain and demonstrate how a direct payment/refund join would
   inflate totals. Write the corrected aggregation without looking at fct_orders.
2. Predict how net receipts change after adding a second partial refund. Verify
   the prediction with both a source query and a dbt mart query.
3. Add a delivery-region attribute end to end. Decide how schema validation
   should evolve, and add an appropriate data-quality assertion.
4. Inject a load failure, inspect all three raw tables, rerun, and explain why
   partial financial facts cannot remain after a transaction rollback.
5. Change an old order with a newer updated_at; load it, then replay the old file.
   Explain why source update time and ingestion time have different purposes.
6. Diagnose a failing dbt reconciliation. Distinguish ingestion success from
   transformation success; propose an atomic publication scheme for a larger system.
7. Run one Airflow logical date, retry it, and backfill three dates. Inspect task
   logs and explain data interval versus execution date.
8. Run on Snowflake, inspect query history and warehouse suspension, and compare
   the behavior with DuckDB. Only then claim Snowflake execution experience.

Interview prompts: Why ELT here? Why integer cents? Where is idempotency enforced?
What changes at 100 million orders? How would CDC deletes be represented? How
would you handle refund-event reporting, privacy, SCD2 dimensions, source freshness,
warehouse concurrency, and a consumer querying during a multi-table rebuild?

Resume bullet template, fill only with measured results:
"Built a retail ELT project using [platforms actually run], processing [measured
rows] into tested order and customer marts; demonstrated duplicate-safe reruns,
late-record handling, reconciliation, and recovery from injected load failures."

9. Load a valid batch without rebuilding. Explain why report now refuses to
   export it. Trigger a dbt test failure and inspect raw.build_state. Distinguish
   the CLI export guard from atomic publication or direct-SQL consumer isolation.
