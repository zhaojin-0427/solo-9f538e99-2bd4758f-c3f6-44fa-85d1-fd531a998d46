"""Hot-segment directory / sealing / cutover system.

A zero-third-party-dependency implementation of the backup hot-segment
directory API, independent durable message queues, sealing workers and the
concurrent cutover acceptance scenario.
"""

__version__ = "1.0.0"

QUEUE_NAME = "segments"
