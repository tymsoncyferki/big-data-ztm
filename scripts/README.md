This is a directory with scripts used in the main pipeline, data processing or for starting the system.

Scripts that are run for analysis only are in the `analysis` subdirectory.
Online and model helpers: `start-online.sh`, `stop-online.sh`, `train-model.sh`,
`test-model.sh`, `load-history.sh`. Airflow runs `run-model.sh` and
`run-history.sh` inside the Spark image; `container_scheduler.py --ml-only`
executes Stage 3 separately from batch cleaning.
