from delta.tables import DeltaTable
from common_utils.logging import get_logger

logger = get_logger("scd.py")

def scd_1(spark, source_df, target_df, key_columns):
    """
        SCD_type_1 function: New records get inserted and existing get updated. 

          Parameters
            ----------
            spark : SparkSession - Activate the Spark session.

            source_df : DataFrame - Transformed source DataFrame.
                

            target_df : str -Fully qualified Delta target table.
            

            key_columns : list - List of columns used to identify a record.
                
            Returns
            -------
            None
    """
    
    #------------------------------------------------------------------------------
    # Logging Info
    #------------------------------------------------------------------------------

    logger.info(
      "Starting SCD Type 1 for target [%s]",
      target_df
  
    )

    logger.info(
      "Scd type1 key columns: %s",
      key_columns
    )

    #------------------------------------------------------------------------------
    # Validating key columns
    #------------------------------------------------------------------------------
    
    # Checking which required key columns are missing
    missing_keys = [
        column
        for column in key_columns
        if column not in source_df.columns
    ]

    # Stop execution if any key column is missing
    if missing_keys:
        raise ValueError(
            f"Missing key columns in source DataFrame: {missing_keys}"
        )

    logger.info("All required key columns are available.")


    #------------------------------------------------------------------------------
    # Checking target table exists
    #------------------------------------------------------------------------------
    if not spark.catalog.tableExists(target_df):

        logger.info(
          f"Target table {target_df} does not exists.",
          target_df
          )

        return False

    #------------------------------------------------------------------------------
    # Get target table
    #------------------------------------------------------------------------------
    target = DeltaTable.forName(
        spark, target_df
    )

    #------------------------------------------------------------------------------
    # Building merge statement
    #------------------------------------------------------------------------------
    merge_condition = " AND ".join(
      [
          f"target.`{column}` = source.`{column}`"
          for column in key_columns
      ]
    )

    logger.info(
        "SCD Type 1 merge condition: %s",
        merge_condition
    )
    
    #------------------------------------------------------------------------------
    # Executing merge statement
    #------------------------------------------------------------------------------

    # Performing SCD Type 1 merge
    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    logger.info(
      "SCD Type 1 merge completed successfully for [%s]",
      target_df
    )

    return True












