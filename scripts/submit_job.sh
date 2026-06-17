#!/usr/bin/env bash
set -e

docker compose exec jobmanager /opt/flink/bin/flink run -py /opt/flink/usrlib/job.py
