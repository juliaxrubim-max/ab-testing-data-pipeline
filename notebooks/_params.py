"""Parâmetros de um notebook: widgets do Databricks quando existirem, argparse caso contrário."""
import argparse


def parametros(**padroes):
    try:
        return {k: dbutils.widgets.get(k) for k in padroes}  # noqa: F821  (só existe no Databricks)
    except NameError:
        p = argparse.ArgumentParser()
        for k, v in padroes.items():
            p.add_argument(f"--{k}", default=v)
        return vars(p.parse_args())
