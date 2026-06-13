import pickle
import logging

import pandas as pd
import numpy as np
from geopy.distance import great_circle

logger = logging.getLogger(__name__)

MODEL_FEATURES = [
    "hour",
    "year",
    "month",
    "day_of_month",
    "day_of_week",

    "gender_cat",
    "merch_cat",
    "cat_id_cat",
    "one_city_cat",
    "us_state_cat",
    "jobs_cat",

    "gender_cat_mean_enc",
    "merch_cat_mean_enc",
    "cat_id_cat_mean_enc",
    "one_city_cat_mean_enc",
    "us_state_cat_mean_enc",
    "jobs_cat_mean_enc",

    "hour_mean_enc",
    "year_mean_enc",
    "month_mean_enc",
    "day_of_month_mean_enc",
    "day_of_week_mean_enc",

    "amount_log",
    "population_city_log",
    "distance_log",
]


def load_preprocessor_artifacts(path="./artifacts/preprocessor.pkl"):

    logger.info("Loading preprocessor artifacts from %s", path)

    with open(path, "rb") as f:
        artifacts = pickle.load(f)

    return artifacts


def add_time_features(df):
    logger.debug("Adding time features...")

    df = df.copy()

    df["transaction_time"] = pd.to_datetime(df["transaction_time"])

    dt = df["transaction_time"].dt

    df["hour"] = dt.hour
    df["year"] = dt.year
    df["month"] = dt.month
    df["day_of_month"] = dt.day
    df["day_of_week"] = dt.dayofweek

    df.drop(columns="transaction_time", inplace=True)

    return df


def add_distance_features(df):
    logger.debug("Calculating distances...")

    df = df.copy()

    df["distance"] = df.apply(
        lambda x: great_circle(
            (x["lat"], x["lon"]),
            (x["merchant_lat"], x["merchant_lon"])
        ).km,
        axis=1
    )

    df.drop(
        columns=["lat", "lon", "merchant_lat", "merchant_lon"],
        inplace=True
    )

    return df


def apply_category_mapping(input_df, artifacts, col):
    """
    Применяет сохранённый маппинг категорий из preprocessor.pkl.
    """

    logger.debug("Encoding category: %s", col)

    input_df = input_df.copy()

    new_col = col + "_cat"
    mapping = artifacts["category_mappings"][col]

    input_df = input_df.merge(mapping, how="left", on=col)

    input_df[new_col] = input_df[new_col].fillna("cat_NAN")

    input_df.drop(columns=col, inplace=True)

    return input_df


def apply_mean_encoding(input_df, artifacts, col):
    """
    Применяет сохранённый mean encoding из preprocessor.pkl.
    """

    input_df = input_df.copy()

    means_tb = artifacts["mean_encodings"][col]

    input_df = input_df.merge(means_tb, how="left", on=col)

    mean_col = f"{col}_mean_enc"

    if mean_col in input_df.columns:
        input_df[mean_col] = input_df[mean_col].fillna(0)

    return input_df


def run_preproc(input_df, artifacts):

    logger.info("Starting preprocessing. Input shape: %s", input_df.shape)

    input_df = input_df.copy()

    input_df.drop(
        columns=["name_1", "name_2", "street", "post_code"],
        errors="ignore",
        inplace=True
    )

    categorical_cols = artifacts["categorical_cols"]
    continuous_cols = artifacts["continuous_cols"].copy()

    for col in categorical_cols:
        input_df = apply_category_mapping(input_df, artifacts, col)

    logger.info("Categorical mapping completed. Shape: %s", input_df.shape)

    input_df = add_time_features(input_df)

    logger.info("Time features added. Shape: %s", input_df.shape)

    mean_encoding_cols = [x + "_cat" for x in categorical_cols]
    mean_encoding_cols.extend(
        ["hour", "year", "month", "day_of_month", "day_of_week"]
    )

    for col in mean_encoding_cols:
        input_df[col] = input_df[col].fillna("cat_NAN")
        input_df = apply_mean_encoding(input_df, artifacts, col)

    logger.info("Mean encoding completed. Shape: %s", input_df.shape)

    input_df = add_distance_features(input_df)

    continuous_cols.append("distance")

    for col in continuous_cols:
        mean_value = artifacts["continuous_means"][col]
        input_df[col] = input_df[col].fillna(mean_value)

        input_df[col + "_log"] = np.log(input_df[col] + 1)

        input_df.drop(columns=col, inplace=True)

    logger.info("Continuous preprocessing completed. Shape: %s", input_df.shape)

    output_df = input_df[MODEL_FEATURES]

    logger.info("Preprocessing finished. Output shape: %s", output_df.shape)

    return output_df