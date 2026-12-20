"""Crash-consistency checks for LangGraph checkpointers, on top of langgraph-checkpoint-conformance.

    from recovery import validate_recovery
    report = await validate_recovery(my_registered_checkpointer)   # same @checkpointer_test object

Saver half only: every check calls the BaseCheckpointSaver API through FaultProxy,
which crashes or fails the n-th put / put_writes before the store sees it, or after
the store took it and before the caller got the answer.
"""
from .checks import RECOVERY_CAPABILITIES, RecoveryReport, validate_recovery
from .fault_proxy import Fault, FaultProxy, SimulatedCrash, WriteFailed

__all__ = ["RECOVERY_CAPABILITIES", "Fault", "FaultProxy", "RecoveryReport",
           "SimulatedCrash", "WriteFailed", "validate_recovery"]
