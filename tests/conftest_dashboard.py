import sys
import types
from pathlib import Path

DASH = Path(__file__).resolve().parents[1] / "dashboard"
if str(DASH) not in sys.path:
    sys.path.insert(0, str(DASH))


def _has_real_cassandra_driver() -> bool:
    try:
        from cassandra import OperationTimedOut  # noqa: F401
        from cassandra.cluster import Cluster, NoHostAvailable  # noqa: F401
        from cassandra.concurrent import execute_concurrent_with_args  # noqa: F401
        from cassandra.connection import ConnectionException  # noqa: F401
        from cassandra.query import SimpleStatement, tuple_factory  # noqa: F401
    except ImportError:
        return False
    return True


def install_cassandra_stub() -> None:
    """Stub cassandra-driver when absent so offline unit tests ignore root cassandra/."""
    if _has_real_cassandra_driver():
        return

    cassandra_mod = types.ModuleType("cassandra")

    class OperationTimedOut(Exception):
        pass

    cassandra_mod.OperationTimedOut = OperationTimedOut

    cluster_mod = types.ModuleType("cassandra.cluster")

    class NoHostAvailable(Exception):
        pass

    class Cluster:
        def __init__(self, *args, **kwargs):
            self.args = args
            self.kwargs = kwargs

        def connect(self, *args, **kwargs):
            raise RuntimeError("cassandra-driver is not installed")

        def shutdown(self):
            pass

    cluster_mod.Cluster = Cluster
    cluster_mod.NoHostAvailable = NoHostAvailable

    concurrent_mod = types.ModuleType("cassandra.concurrent")

    def execute_concurrent_with_args(*args, **kwargs):
        raise RuntimeError("cassandra-driver is not installed")

    concurrent_mod.execute_concurrent_with_args = execute_concurrent_with_args

    connection_mod = types.ModuleType("cassandra.connection")

    class ConnectionException(Exception):
        pass

    connection_mod.ConnectionException = ConnectionException

    query_mod = types.ModuleType("cassandra.query")

    class SimpleStatement:
        def __init__(self, query_string, fetch_size=None, **kwargs):
            self.query_string = query_string
            self.fetch_size = fetch_size

    def tuple_factory(colnames, rows):
        return rows

    query_mod.SimpleStatement = SimpleStatement
    query_mod.tuple_factory = tuple_factory

    cassandra_mod.cluster = cluster_mod
    cassandra_mod.concurrent = concurrent_mod
    cassandra_mod.connection = connection_mod
    cassandra_mod.query = query_mod

    sys.modules["cassandra"] = cassandra_mod
    sys.modules["cassandra.cluster"] = cluster_mod
    sys.modules["cassandra.concurrent"] = concurrent_mod
    sys.modules["cassandra.connection"] = connection_mod
    sys.modules["cassandra.query"] = query_mod


install_cassandra_stub()
