"""Negative Pyright control. The package gate checks this file separately."""

from m19_consumer import report, scheduling

from continuum.v2 import CodecRegistry

registry = CodecRegistry()
report_codec = registry.register("action", report.ACTION_SCHEMA, report.WriteReport)
registry.pack(report_codec, scheduling.ACTION)
