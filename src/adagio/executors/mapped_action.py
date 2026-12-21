"""Run one mapped action through Rachis and report its cells."""

from rachis.sdk import Context


class CellReportingContext(Context):
    """Run Rachis's cells one after another and report each as it settles."""

    def __init__(self, action_obj=None, parent=None, *, telemetry=None):
        super().__init__(action_obj, parent=parent)
        self.telemetry = parent.telemetry if parent is not None else telemetry

    def _dispatch_cells_(self, cells, *, cleanup):
        counts = {"total": len(cells), "completed": 0, "failed": 0}
        self.telemetry.cells(**counts)
        futures = {}
        for coord, cell in cells.items():
            # Rachis's context evaluates every cell it is handed before it
            # returns, so hand it one at a time to report after each.
            settled, _ = super()._dispatch_cells_({coord: cell}, cleanup=cleanup)
            futures.update(settled)
            failed = settled[coord].exception() is not None
            counts["failed" if failed else "completed"] += 1
            self.telemetry.cells(**counts)
        return futures, ()


def run_mapped_action(action, kwargs, telemetry):
    """Let Rachis split the action into cells and run them here, in order."""
    with CellReportingContext(telemetry=telemetry) as ctx:
        # The total stays blank until Rachis has planned the cells.
        telemetry.cells(total=None, completed=0)
        # ctx.get_action would look the plugin up again by name with every
        # underscore turned into a hyphen, which misses a plugin registered
        # with an underscore. Bind the action the worker already resolved.
        call = action._outer_bind(lambda: CellReportingContext(action, parent=ctx))
        return call(**kwargs)
