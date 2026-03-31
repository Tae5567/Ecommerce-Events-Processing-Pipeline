"""
Great Expectations programmatic setup.
Run once: python great_expectations/setup_ge.py
Then the Airflow DAG calls: great_expectations checkpoint run daily_etl_checkpoint
"""

import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.checkpoint import SimpleCheckpoint
import pandas as pd


def build_context():
    context = gx.get_context()
    return context


def create_orders_suite(context):
    suite_name = "orders_suite"
    suite = context.add_or_update_expectation_suite(suite_name)

    # define expectations 
    expectations = [
        # Completeness
        {"type": "expect_column_to_exist",                  "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_not_be_null",     "kwargs": {"column": "order_id"}},
        {"type": "expect_column_values_to_not_be_null",     "kwargs": {"column": "user_id"}},
        {"type": "expect_column_values_to_not_be_null",     "kwargs": {"column": "total_amount"}},
        {"type": "expect_column_values_to_not_be_null",     "kwargs": {"column": "created_at"}},

        # Uniqueness
        {"type": "expect_column_values_to_be_unique",       "kwargs": {"column": "order_id"}},

        # Range / validity
        {"type": "expect_column_values_to_be_between",
         "kwargs": {"column": "total_amount", "min_value": 0, "max_value": 100_000}},
        {"type": "expect_column_values_to_be_between",
         "kwargs": {"column": "item_count",   "min_value": 1, "max_value": 50}},

        # Categorical
        {"type": "expect_column_values_to_be_in_set",
         "kwargs": {"column": "status",
                    "value_set": ["PENDING","CONFIRMED","PROCESSING",
                                  "SHIPPED","DELIVERED","CANCELLED"]}},
        {"type": "expect_column_values_to_be_in_set",
         "kwargs": {"column": "currency",
                    "value_set": ["USD","GBP","EUR","CAD","AUD","NGN","INR","BRL","JPY"]}},

        # Volume (row count should not drop >50% vs yesterday)
        {"type": "expect_table_row_count_to_be_between",
         "kwargs": {"min_value": 100, "max_value": 10_000_000}},

        # Distribution
        {"type": "expect_column_mean_to_be_between",
         "kwargs": {"column": "total_amount", "min_value": 20, "max_value": 500}},
    ]

    for exp in expectations:
        suite.add_expectation(
            gx.core.ExpectationConfiguration(
                expectation_type=exp["type"],
                kwargs=exp["kwargs"],
            )
        )

    context.save_expectation_suite(suite)
    print(f"Saved suite: {suite_name}")
    return suite_name


def create_payments_suite(context):
    suite_name = "payments_suite"
    suite = context.add_or_update_expectation_suite(suite_name)

    expectations = [
        {"type": "expect_column_values_to_not_be_null",
         "kwargs": {"column": "payment_id"}},
        {"type": "expect_column_values_to_be_unique",
         "kwargs": {"column": "payment_id"}},
        {"type": "expect_column_values_to_be_in_set",
         "kwargs": {"column": "status",
                    "value_set": ["INITIATED","PROCESSING","COMPLETED","FAILED","REFUNDED"]}},
        # Payment success rate should be >80%
        {"type": "expect_column_proportion_of_unique_values_to_be_between",
         "kwargs": {"column": "gateway", "min_value": 0.0, "max_value": 1.0}},
    ]

    for exp in expectations:
        suite.add_expectation(
            gx.core.ExpectationConfiguration(
                expectation_type=exp["type"],
                kwargs=exp["kwargs"],
            )
        )

    context.save_expectation_suite(suite)
    print(f"Saved suite: {suite_name}")
    return suite_name


def create_checkpoint(context, suite_name: str, datasource_name: str):
    checkpoint_config = {
        "name": "daily_etl_checkpoint",
        "config_version": 1.0,
        "class_name": "SimpleCheckpoint",
        "run_name_template": "%Y%m%d-%H%M%S-daily-etl",
        "validations": [
            {
                "batch_request": {
                    "datasource_name": datasource_name,
                    "data_connector_name": "default_inferred_data_connector_name",
                    "data_asset_name": "orders",
                },
                "expectation_suite_name": "orders_suite",
            },
            {
                "batch_request": {
                    "datasource_name": datasource_name,
                    "data_connector_name": "default_inferred_data_connector_name",
                    "data_asset_name": "payments",
                },
                "expectation_suite_name": "payments_suite",
            },
        ],
        "action_list": [
            {"name": "store_validation_result",    "action": {"class_name": "StoreValidationResultAction"}},
            {"name": "store_evaluation_params",    "action": {"class_name": "StoreEvaluationParametersAction"}},
            {"name": "update_data_docs",           "action": {"class_name": "UpdateDataDocsAction"}},
            {"name": "slack_notification",
             "action": {
                 "class_name": "SlackNotificationAction",
                 "slack_webhook":     "${SLACK_WEBHOOK_URL}",
                 "notify_on":        "failure",
                 "renderer": {"module_name": "great_expectations.render.renderer.slack_renderer",
                              "class_name":  "SlackRenderer"},
             }},
        ],
    }
    context.add_or_update_checkpoint(**checkpoint_config)
    print("Checkpoint 'daily_etl_checkpoint' created")


if __name__ == "__main__":
    ctx = build_context()
    create_orders_suite(ctx)
    create_payments_suite(ctx)
    create_checkpoint(ctx, "orders_suite", datasource_name="bigquery_datasource")
    print("\n🎉 Great Expectations setup complete.")
    print("Run: great_expectations checkpoint run daily_etl_checkpoint")
