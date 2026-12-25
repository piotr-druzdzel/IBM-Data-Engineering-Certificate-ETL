"""The two ways in which a run can fail for a known reason, each with its own exit code."""


class PipelineError(Exception):
    exit_code = 1


class SourceUnavailable(PipelineError):
    """A source could not be reached, or it does not have what was asked for."""

    exit_code = 3


class CheckFailed(PipelineError):
    """The data arrived, but it is not what it should be. Nothing is loaded."""

    exit_code = 4
