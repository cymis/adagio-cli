"""Run one mapped action through Rachis and report its cells."""

from threading import Lock

from rachis.sdk import ParallelContext, Results
from rachis.sdk.parallel_config import ParallelConfig


class CellReportingContext(ParallelContext):
    """Observe Rachis's per-coordinate futures while it owns cell execution."""

    def __init__(self, action_obj=None, parent=None, *, telemetry=None):
        super().__init__(action_obj, parent=parent)
        self.telemetry = parent.telemetry if parent is not None else telemetry

    def _dispatch_cells_(self, cells, *, cleanup):
        counts = {"total": len(cells), "completed": 0, "failed": 0}
        lock = Lock()
        self.telemetry.cells(**counts)
        futures, batches = super()._dispatch_cells_(cells, cleanup=cleanup)

        def record(future):
            if future.cancelled():
                return
            with lock:
                counts["completed" if future.exception() is None else "failed"] += 1
                self.telemetry.cells(**counts)

        for future in futures.values():
            future.add_done_callback(record)
        return futures, batches


def run_mapped_action(action, kwargs, telemetry):
    """Let Rachis split the action into cells and run them in this environment.

    Rachis uses its own worker configuration, so nothing about it is exposed to
    the person running the pipeline.
    """
    with ParallelConfig(), CellReportingContext(telemetry=telemetry) as ctx:
        # The total stays blank until Rachis has planned the cells.
        telemetry.cells(total=None, completed=0)
        # ctx.get_action would look the plugin up again by name with every
        # underscore turned into a hyphen, which misses a plugin registered
        # with an underscore. Bind the action the worker already resolved.
        call = action._outer_bind(lambda: CellReportingContext(action, parent=ctx))
        return Results._result(call(**kwargs))
