import logging

from common.log import get_logger


def test_get_logger_returns_named_logger():
    logger = get_logger("boston311.test")
    assert isinstance(logger, logging.Logger)
    assert logger.name == "boston311.test"
