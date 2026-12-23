import pyspark.sql.functions as F
from common_utils.logging import get_logger

logger = get_logger("generic_function")

    
def rename_columns(df, mapping):
    """
    df : dataframe
    mapping: A dictionary containing the old column names and their new names.

    Rename columns using a dictionary.
    Missing columns are ignored.
    """

    for old_name, new_name in mapping.items():

        if old_name in df.columns:
            logger.info(
                "Renaming column [%s] to [%s]",
                old_name,
                new_name
            )

            df = df.withColumnRenamed(old_name, new_name)
            #(withColumnRenamed() returns a new DataFrame. That's why we assign it back to df)

        else:
            logger.info(
                "Column [%s] not found. Skipping rename.",
                old_name
            )

    return df



def safe_cast_columns(df, mapping):
    """
    Safely cast columns to the specified data types using try_cast.
    For integral data types, first cast to DOUBLE.
    Missing columns are ignored.
    """

    INTEGRAL_TYPES = {
    "byte",
    "short",
    "int",
    "integer",
    "long" }

    for column, target_type in mapping.items():

        if column not in df.columns:

            logger.warning(
                "Column [%s] not found. Skipping cast.",
                column
            )

            continue

            logger.info(
                "Casting column [%s] to [%s]",
                column,
                target_type
            )

            # For integral types, cast to DOUBLE first
            if target_type.lower() in INTEGRAL_TYPES:

                expression = (
                    f"try_cast("
                    f"try_cast(`{column}` AS DOUBLE)"
                    f" AS {target_type})"
                )

            else:

                expression = f"try_cast(`{column}` AS {target_type})"

            df = df.withColumn(
                column, 
                F.expr(expression)
                )

    return df





