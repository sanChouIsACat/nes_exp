FROM nes-exp-runtime:local
COPY replay.py replay_core.py /opt/replay/
COPY replay-deps /opt/replay-deps
ENV PYTHONPATH=/opt/replay-deps
ENTRYPOINT ["python3", "/opt/replay/replay.py"]
