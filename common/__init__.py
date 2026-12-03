"""Infrastructure helpers shared by both modules.

This package holds only infrastructure that has no business logic (CSV I/O,
logging and process-lifecycle helpers). It lets ``market_data`` and
``order_executor`` stay independent of each other without duplicating that
plumbing.
"""
