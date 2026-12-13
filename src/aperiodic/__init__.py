__version__ = "4.5.1"

from .auth import (
    LoginResult,
    LogoutResult,
    credentials_path,
    default_api_key,
    login,
    logout,
    whoami,
)
from .client import AperiodicDataError, APIError, DownloadError
from .endpoints.derivative import get_derivative_metrics, get_derivative_metrics_async
from .endpoints.market_data import (
    get_ohlcv,
    get_ohlcv_async,
    get_twap,
    get_twap_async,
    get_vwap,
    get_vwap_async,
)
from .endpoints.metrics import get_metrics, get_metrics_async
from .endpoints.stream import (
    ChannelRejection,
    Stream,
    StreamClosedError,
    StreamMessage,
    StreamReplay,
    StreamSubscription,
    StreamSubscriptionError,
    StreamWarning,
    stream,
)
from .endpoints.symbols import get_symbols, get_symbols_async
from .types import (
    DerivativeMetric,
    Exchange,
    Interval,
    L1Metric,
    L2Metric,
    OutputFormat,
    StreamChannel,
    TimestampType,
    TradeMetric,
)

__all__ = [
    "APIError",
    "AperiodicDataError",
    "ChannelRejection",
    "DerivativeMetric",
    "DownloadError",
    "Exchange",
    "Interval",
    "L1Metric",
    "L2Metric",
    "LoginResult",
    "LogoutResult",
    "OutputFormat",
    "Stream",
    "StreamChannel",
    "StreamClosedError",
    "StreamMessage",
    "StreamReplay",
    "StreamSubscription",
    "StreamSubscriptionError",
    "StreamWarning",
    "TimestampType",
    "TradeMetric",
    "credentials_path",
    "default_api_key",
    "get_derivative_metrics",
    "get_derivative_metrics_async",
    "get_metrics",
    "get_metrics_async",
    "get_ohlcv",
    "get_ohlcv_async",
    "get_symbols",
    "get_symbols_async",
    "get_twap",
    "get_twap_async",
    "get_vwap",
    "get_vwap_async",
    "login",
    "logout",
    "stream",
    "whoami",
]
