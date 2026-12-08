class MiniDbtError(Exception):
    """Base exception for Mini dbt errors."""


class ConfigError(MiniDbtError):
    pass


class ParseError(MiniDbtError):
    pass


class DagError(MiniDbtError):
    pass


class ExecutionError(MiniDbtError):
    pass
