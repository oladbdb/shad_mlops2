import logging
import os

from catboost import CatBoostClassifier


logger = logging.getLogger(__name__)

MODEL_PATH = os.getenv("MODEL_PATH", "./models/my_catboost.cbm")

# Принудительно отключаем GPU
os.environ["CUDA_VISIBLE_DEVICES"] = "-1"

logger.info("Importing pretrained CatBoost model...")

model = CatBoostClassifier()
model.load_model(MODEL_PATH)

logger.info("Pretrained CatBoost model imported successfully")


def make_pred(processed_df):

    y_proba = model.predict_proba(processed_df)[:, 1]

    score = float(y_proba[0])

    logger.info("Prediction complete. Score: %.6f", score)

    return score