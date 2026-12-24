from pathlib import Path

import pandas as pd


def save_bronze(df: pd.DataFrame, base_dir: Path, source: str, partition: str) -> Path:
    """Save a DataFrame as Parquet under base_dir/source/partition/.

    Writing again to the same partition replaces the file, so reruns of
    the same period leave a single copy.
    """
    path = base_dir / source / partition / f"{source}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    return path
