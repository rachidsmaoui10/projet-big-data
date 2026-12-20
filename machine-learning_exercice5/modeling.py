"""Modèles candidats et métriques communes pour une comparaison équitable."""

import numpy as np
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from features import CATEGORICAL, for_catboost

MODELS = ("ridge", "lightgbm", "catboost")
SEED = 42
MAX_ITERATIONS = 350


def fit_model(name, x, y, validation=None, iterations=MAX_ITERATIONS):
    """Ajuster un candidat avec les mêmes caractéristiques d'entrée.

    Parameters
    ----------
    name : str
        ridge, lightgbm ou catboost.
    x : pandas.DataFrame
        Caractéristiques d'entraînement.
    y : numpy.ndarray
        Cible positive en dollars.
    validation : tuple or None, default=None
        Caractéristiques et cible de validation, jamais le test final.
    iterations : int, default=350
        Nombre maximal d'itérations du boosting.

    Returns
    -------
    tuple
        Estimateur ajusté et nombre effectif d'itérations, si applicable.
    """
    categorical = [c for c in CATEGORICAL if c in x.columns]
    numeric = [c for c in x.columns if c not in categorical]
    if name == "ridge":
        prep = ColumnTransformer([
            ("num", Pipeline([
                ("impute", SimpleImputer(strategy="constant", fill_value=-1)),
                ("scale", StandardScaler()),
            ]), numeric),
            ("cat", OneHotEncoder(handle_unknown="ignore"), categorical),
        ])
        model = Pipeline([
            ("preprocess", prep),
            ("regressor", Ridge(alpha=1.0, solver="lsqr")),
        ])
        model.fit(x, y)
        return model, None

    if name == "lightgbm":
        import lightgbm as lgb

        model = lgb.LGBMRegressor(
            objective="regression", n_estimators=iterations,
            learning_rate=0.07, num_leaves=63, min_child_samples=40,
            reg_lambda=1.0, n_jobs=4, random_state=SEED,
            deterministic=True, force_col_wise=True, verbosity=-1,
        )
        options = {"categorical_feature": categorical}
        if validation is not None:
            options.update(
                eval_set=[validation],
                eval_metric="rmse",
                callbacks=[
                    lgb.early_stopping(30, verbose=False),
                    lgb.log_evaluation(50),
                ],
            )
        model.fit(x, y, **options)
        effective = model.best_iteration_ or model.n_estimators_
        return model, int(effective)

    if name == "catboost":
        from catboost import CatBoostRegressor

        model = CatBoostRegressor(
            iterations=iterations, depth=7, learning_rate=0.08,
            loss_function="RMSE", eval_metric="RMSE", thread_count=4,
            random_seed=SEED, boosting_type="Plain",
            max_ctr_complexity=2, allow_writing_files=False,
            used_ram_limit="3gb", verbose=50,
        )
        options = {"cat_features": categorical}
        if validation is not None:
            vx, vy = validation
            options.update(
                eval_set=(for_catboost(vx), vy),
                early_stopping_rounds=30,
                use_best_model=True,
            )
        model.fit(for_catboost(x), y, **options)
        return model, int(model.tree_count_)

    raise ValueError(f"Modèle inconnu : {name}")


def predict(model, name, features):
    """Prédire des montants non négatifs selon le contrat d'inférence.

    Parameters
    ----------
    model : object
        Estimateur entraîné.
    name : str
        Type de l'estimateur.
    features : pandas.DataFrame
        Variables validées.

    Returns
    -------
    numpy.ndarray
        Montants estimés en USD, bornés inférieurement à zéro.
    """
    frame = for_catboost(features) if name == "catboost" else features
    result = np.asarray(model.predict(frame), dtype="float64")
    if result.shape != (len(features),) or not np.isfinite(result).all():
        raise ValueError("Sortie du modèle invalide.")
    return np.maximum(result, 0.0)


def metrics(y, predicted):
    """Calculer RMSE, MAE et biais sur des prédictions de prix.

    Parameters
    ----------
    y : numpy.ndarray
        Montants observés.
    predicted : numpy.ndarray
        Montants estimés.

    Returns
    -------
    dict
        Métriques en USD.
    """
    error = predicted - y
    return {
        "rmse": float(np.sqrt(np.mean(error**2))),
        "mae": float(np.mean(np.abs(error))),
        "bias": float(np.mean(error)),
    }
