
import logging

import yaml
from mlflow.tracking import MlflowClient

logger = logging.getLogger(__name__)

logging.basicConfig(level=logging.INFO)


def load_cfg():

    with open(
        'ml/demand_forecasting/config.yaml',
        encoding='utf-8'
    ) as f:

        return yaml.safe_load(f)


def promote_to_staging(run_id):

    cfg = load_cfg()

    client = MlflowClient(
        tracking_uri=cfg['mlflow']['tracking_uri']
    )

    name = cfg['mlflow']['model_name']

    vers = client.search_model_versions(
        f"name='{name}'"
    )

    target = next(
        (v for v in vers if v.run_id == run_id),
        None
    )

    if not target:

        logger.error(f'No version for run: {run_id}')

        return

    client.transition_model_version_stage(
        name=name,
        version=target.version,
        stage='Staging',
        archive_existing_versions=False
    )

    logger.info(
        f'Version {target.version} -> Staging'
    )


def promote_to_production(version, mae, mape):

    cfg = load_cfg()

    client = MlflowClient(
        tracking_uri=cfg['mlflow']['tracking_uri']
    )

    thresh = cfg['registry']

    if mae > thresh['mae_max']:

        logger.warning(
            f'MAE {mae:.2f} > '
            f'threshold {thresh["mae_max"]} -- skip'
        )

        return False

    if mape > thresh['mape_max']:

        logger.warning(
            f'MAPE {mape:.2%} > '
            f'threshold {thresh["mape_max"]} -- skip'
        )

        return False

    client.transition_model_version_stage(
        name=cfg['mlflow']['model_name'],
        version=version,
        stage='Production',
        archive_existing_versions=True
    )

    logger.info(
        f'Version {version} -> Production '
        f'(MAE={mae:.2f})'
    )

    return True


def get_champion_mae():

    cfg = load_cfg()

    client = MlflowClient(
        tracking_uri=cfg['mlflow']['tracking_uri']
    )

    vers = client.search_model_versions(
        f"name='{cfg['mlflow']['model_name']}'"
    )

    prod = [
        v for v in vers
        if v.current_stage == 'Production'
    ]

    if not prod:

        return float('inf')

    run = client.get_run(prod[0].run_id)

    return run.data.metrics.get(
        'mae',
        float('inf')
    )


def auto_promote(run_id, mae, mape):

    promote_to_staging(run_id)

    champion_mae = get_champion_mae()

    improvement = (
        (champion_mae - mae) / champion_mae
        if champion_mae != float('inf')
        else 1.0
    )

    logger.info(
        f'Champion MAE: {champion_mae:.2f} | '
        f'New MAE: {mae:.2f} | '
        f'Improvement: {improvement:.1%}'
    )

    cfg = load_cfg()

    client = MlflowClient(
        tracking_uri=cfg['mlflow']['tracking_uri']
    )

    min_imp = cfg['registry']['min_improvement_pct']

    if improvement >= min_imp:

        vers = client.search_model_versions(
            f"name='{cfg['mlflow']['model_name']}'"
        )

        staging = [
            v for v in vers
            if v.current_stage == 'Staging'
        ]

        if staging:

            ok = promote_to_production(
                staging[0].version,
                mae,
                mape
            )

            if ok:

                logger.info(
                    'New champion in Production!'
                )

                return True

    else:

        logger.info('Champion retained')

    return False


def list_versions():

    cfg = load_cfg()

    client = MlflowClient(
        tracking_uri=cfg['mlflow']['tracking_uri']
    )

    vers = client.search_model_versions(
        f"name='{cfg['mlflow']['model_name']}'"
    )

    for v in sorted(
        vers,
        key=lambda x: int(x.version)
    ):

        print(
            f'  v{v.version} | '
            f'{v.current_stage:<12} | '
            f'run: {v.run_id[:8]}'
        )


if __name__ == '__main__':

    list_versions()
